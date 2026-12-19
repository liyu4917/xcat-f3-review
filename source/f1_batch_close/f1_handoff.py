# -*- coding: utf-8 -*-
"""
F1 · 三阶段交接状态机 + 两步提交边界（f1_batch_close 独立通道）

编排 F0 §7.1 时序，状态链（交付物②/§16-2）：
  PREPARE(reserve+handoff) → ACK_PERSISTED → OWNERSHIP_COMMITTED → EXECUTE_GRANTED
  → SUBMIT_INTENT → CALL_AUTHORIZED → SUBMITTED

安全不变量（全部由 f1_db 条件事务强制，状态机只做编排与 fail-closed）：
- 意图登记(mark intent)与调用授权(call attempt)两步事务成功前，EA 不得下单。
- 同一 client_intent_id 调用次数 ≤1（call_attempted CHECK + 条件更新）。
- lease_version 全程恒定；只有 acquire 时确定，三阶段中途禁止再次 +1。
- GRANT 六元 + fence 校验；EMERGENCY 后旧 GRANT/intent 不复活。

本模块只编排事务调用，不碰快车道 v1、不调用任何真实交易接口（MT5 由注入的 executor 模拟）。
"""
from __future__ import annotations

import uuid

from f1_db import (
    Repo, Database, Grant,
    ConflictDenied, StaleLeaseRejected, FenceRejected, CallAttemptRejected, HandoffError,
    CH_EA_BATCH, CH_PYTHON_TICKET,
    LS_RESERVED, LS_HANDED_OFF, LS_PREPARED, LS_OWNERSHIP_COMMITTED, LS_EXECUTE_GRANTED,
    LS_SUBMITTED, LS_RELEASED, LS_CONFLICT_SKIP, LS_FROZEN, LS_UNKNOWN,
    BATCH_PREPARING, BATCH_AWAITING_ACK, BATCH_EXECUTING,
    GS_EXECUTE_GRANTED, FENCE_NORMAL, FENCE_EMERGENCY,
    IS_COMMITTED, IS_CALL_AUTHORIZED, IS_SUBMITTED, IS_IN_FLIGHT,
    SS_LOCAL_SUBMITTED, _now_ms,
)


def new_uuid() -> str:
    return str(uuid.uuid4())


class HandoffResult:
    """一次 ticket 交接的结果摘要，便于测试断言。"""

    def __init__(self, ticket, state, lease_version=None, grant_seq=None,
                 client_intent_id=None, call_attempted=0, skipped=False):
        self.ticket = ticket
        self.state = state
        self.lease_version = lease_version
        self.grant_seq = grant_seq
        self.client_intent_id = client_intent_id
        self.call_attempted = call_attempted
        self.skipped = skipped

    def __repr__(self):
        return (f"HandoffResult(ticket={self.ticket}, state={self.state}, "
                f"lv={self.lease_version}, seq={self.grant_seq}, "
                f"call_attempted={self.call_attempted}, skipped={self.skipped})")


class BatchHandoff:
    """单批次的三阶段交接控制器。一个实例对应一个 batch_id。"""

    def __init__(self, repo: Repo, batch_id: str, terminal_id: str,
                 owner_instance_id: str, source_id="test-source", master_login=0,
                 source_epoch="e1", trigger_event_key=None, direction="ALL",
                 clock=_now_ms):
        self.repo = repo
        self.db = repo.db
        self.batch_id = batch_id
        self.terminal_id = terminal_id
        self.owner_id = owner_instance_id
        self.source_id = source_id
        self.master_login = master_login
        self.source_epoch = source_epoch
        self.trigger_key = trigger_event_key or batch_id
        self.direction = direction
        self.clock = clock
        self._tickets = {}   # ticket -> dict（冻结快照的目标信息）

    # ---- 阶段 0：建批 + 冻结快照 + 全部 ticket 仲裁（单事务，§5.4）

    def prepare(self, targets, baseline_deals=None) -> list:
        """targets: [{ticket, identifier, mapping_id, symbol, side, volume, step, units, remaining_units}]
        返回每 ticket 的 HandoffResult；CONFLICT 的 ticket 标 CONFLICT_SKIP 照常入批，不整批回滚。"""
        baseline_deals = baseline_deals or {}
        results = []
        with self.db.tx() as cur:
            cur.execute(
                "INSERT INTO batch_close_orders"
                "(batch_id, source_id, master_login, source_epoch, trigger_event_key, direction, "
                " batch_state, created_at_ms) VALUES(?,?,?,?,?,?,?,?)",
                (self.batch_id, self.source_id, self.master_login, self.source_epoch,
                 self.trigger_key, self.direction, BATCH_PREPARING, self.clock()))
            self.repo._ensure_fence(cur, self.terminal_id)
            self.repo._ensure_grant_counter(cur, self.terminal_id)
            now = self.clock()
            for t in targets:
                ticket = int(t["ticket"])
                ident = int(t["identifier"])
                try:
                    grant = self.repo._acquire_close_right(
                        cur, self.terminal_id, ticket, ident, CH_EA_BATCH,
                        self.owner_id, now, self.batch_id, now)
                except ConflictDenied:
                    # 逐 ticket 仲裁结果：冲突跳过，不整批回滚（P0-4）
                    cur.execute(
                        "INSERT INTO batch_close_tickets"
                        "(batch_id, terminal_id, position_ticket, position_identifier, mapping_id, symbol, side, "
                        " target_volume, volume_step, target_volume_units, baseline_remaining_units, "
                        " grant_state, submit_state, owner_state, lease_version, updated_at_ms) "
                        "VALUES(?,?,?,?,?,?,?,?,?,?,?, 'NONE','NONE',?,0,?)",
                        (self.batch_id, self.terminal_id, ticket, ident, int(t["mapping_id"]),
                         t.get("symbol"), t.get("side"), float(t["volume"]), float(t["step"]),
                         int(t["units"]), int(t.get("remaining_units", int(t["units"]))),
                         LS_CONFLICT_SKIP, now))
                    results.append(HandoffResult(ticket, LS_CONFLICT_SKIP, skipped=True))
                    continue
                # 身份层
                cur.execute(
                    "INSERT OR IGNORE INTO batch_close_positions"
                    "(batch_id, terminal_id, position_identifier, mapping_id, symbol, side, snapshot_version) "
                    "VALUES(?,?,?,?,?,?,?)",
                    (self.batch_id, self.terminal_id, ident, int(t["mapping_id"]),
                     t.get("symbol"), t.get("side"), int(t.get("snapshot_version", 1))))
                cur.execute(
                    "INSERT INTO batch_close_tickets"
                    "(batch_id, terminal_id, position_ticket, position_identifier, mapping_id, symbol, side, "
                    " target_volume, volume_step, target_volume_units, baseline_deal_ticket, "
                    " baseline_remaining_units, grant_state, submit_state, owner_state, lease_version, updated_at_ms) "
                    "VALUES(?,?,?,?,?,?,?,?,?,?,?,?, 'NONE','NONE',?,?,?)",
                    (self.batch_id, self.terminal_id, ticket, ident, int(t["mapping_id"]),
                     t.get("symbol"), t.get("side"), float(t["volume"]), float(t["step"]),
                     int(t["units"]), baseline_deals.get(ticket),
                     int(t.get("remaining_units", int(t["units"]))),
                     LS_RESERVED, grant.lease_version, now))
                self._tickets[ticket] = {
                    "identifier": ident, "mapping_id": int(t["mapping_id"]),
                    "symbol": t.get("symbol"), "side": t.get("side"),
                    "lease_version": grant.lease_version,
                }
                results.append(HandoffResult(ticket, LS_RESERVED, lease_version=grant.lease_version))
            # RESERVED → HANDED_OFF（持锁内逐 ticket 推进）
            for t in targets:
                ticket = int(t["ticket"])
                if ticket in self._tickets:
                    self.repo._advance_owner(cur, self.batch_id, self.terminal_id, ticket,
                                             LS_RESERVED, LS_HANDED_OFF, self._tickets[ticket]["lease_version"])
        # 提交后更新结果态
        for r in results:
            if not r.skipped:
                r.state = LS_HANDED_OFF
        return results

    # ---- 阶段 1：EA 持久化命令 → ACK_PERSISTED → PREPARED

    def ack_persisted(self, ticket) -> str:
        """EA ACK_PERSISTED：HANDED_OFF → PREPARED。仍禁下单。"""
        lv = self._tickets[ticket]["lease_version"]
        self.repo.advance_owner(self.batch_id, self.terminal_id, ticket,
                                LS_HANDED_OFF, LS_PREPARED, lv)
        self.db.query_one(  # 记录 ack 时间
            "SELECT 1 FROM batch_close_tickets WHERE batch_id=?", (self.batch_id,))
        with self.db.tx() as cur:
            cur.execute(
                "UPDATE batch_close_tickets SET ack_persisted_ms=?, updated_at_ms=? "
                "WHERE batch_id=? AND terminal_id=? AND position_ticket=? AND lease_version=?",
                (self.clock(), self.clock(), self.batch_id, self.terminal_id, ticket, lv))
        return LS_PREPARED

    # ---- 阶段 2：commit ownership（不可回退）+ 分配 grant_seq

    def commit_ownership(self, ticket, ea_epoch=None) -> int:
        lv = self._tickets[ticket]["lease_version"]
        seq = self.repo.commit_ownership(self.batch_id, self.terminal_id, ticket,
                                         ea_epoch or self.clock(), lv)
        return seq

    def commit_all(self, exempt=(LS_CONFLICT_SKIP,)):
        """批次汇总：对所有非跳过 ticket commit。"""
        seqs = {}
        for ticket, info in self._tickets.items():
            seqs[ticket] = self.commit_ownership(ticket)
        return seqs

    # ---- 阶段 3：签发 GRANT → ACK_GRANTED（EXECUTE_GRANTED，仍禁下单）

    def issue_grant(self, ticket, grant_seq) -> int:
        """签发 GRANT：写 grant_state + 围栏代次；读取当前 fence epoch 作为 grant.emergency_epoch。"""
        fence = self.repo.read_emergency_fence(self.terminal_id)
        if fence is None or fence["emergency_state"] != FENCE_NORMAL:
            raise FenceRejected("cannot issue grant while emergency")
        lv = self._tickets[ticket]["lease_version"]
        epoch = int(fence["emergency_epoch"])
        self.repo.mark_grant_issued(self.batch_id, self.terminal_id, ticket, grant_seq, epoch)
        with self.db.tx() as cur:
            cur.execute(
                "UPDATE batch_close_tickets SET grant_acked_ms=?, updated_at_ms=? "
                "WHERE batch_id=? AND terminal_id=? AND position_ticket=? AND lease_version=?",
                (self.clock(), self.clock(), self.batch_id, self.terminal_id, ticket, lv))
        return epoch

    # ---- 步骤 4：SUBMIT_INTENT（意图登记，不是调用授权）

    def submit_intent(self, ticket, client_intent_id, grant_seq, grant_epoch) -> None:
        info = self._tickets[ticket]
        self.repo.create_submit_intent(
            self.batch_id, self.terminal_id, ticket, client_intent_id,
            grant_seq, info["lease_version"], grant_epoch, info["identifier"])

    # ---- 步骤 5：MARK_CALL_ATTEMPTED（一次性调用授权）

    def mark_call_attempted(self, ticket, client_intent_id, grant_seq, grant_epoch) -> None:
        info = self._tickets[ticket]
        self.repo.mark_intent_call_attempted(
            self.batch_id, self.terminal_id, ticket, client_intent_id,
            grant_seq, grant_epoch, info["identifier"], info["lease_version"])

    def mark_call_attempted_batch(self, intents, hook=None) -> int:
        """GPT P0-1：批次级原子授权。intents: [TicketIntent-like]，逐张带
        ticket/client_intent_id/grant_seq/grant_epoch/identifier/lease_version。
        hook(cur, index) 仅测试注入中途 EMERGENCY。一个事务整批提交或整批回滚。"""
        items = [{
            "ticket": int(ti.ticket),
            "client_intent_id": ti.client_intent_id,
            "grant_seq": int(ti.grant_seq),
            "emergency_epoch": int(ti.grant_epoch),
            "identifier": int(ti.identifier),
            "lease_version": int(ti.lease_version),
        } for ti in intents]
        return self.repo.mark_intents_call_attempted_batch(
            self.batch_id, self.terminal_id, items, hook=hook)

    # ---- 步骤 6：EA 下单（由注入 executor 模拟；最多一次）

    def submit_to_mt(self, ticket, client_intent_id, executor, terminal_request_id,
                     order_ticket, retcode=0):
        """只有 call_attempted=1 才调用 executor（真实环境为 OrderSendAsync），且只调一次。"""
        if not self.repo.assert_call_authorized(self.batch_id, self.terminal_id, ticket, client_intent_id):
            raise CallAttemptRejected("no call authorization — EA must not call OrderSendAsync")
        result = executor(ticket, client_intent_id)
        self.repo.record_terminal_result(client_intent_id, terminal_request_id, order_ticket, retcode,
                                         terminal_id=self.terminal_id, batch_id=self.batch_id)
        return result

    # ---- 围栏校验（EA 提交前预检，真正裁决在 DB 事务）

    def read_fence(self):
        return self.repo.read_emergency_fence(self.terminal_id)

    def emergency_check_before_submit(self, ticket, client_intent_id, grant_epoch):
        """EA 重启/恢复提交前的围栏守卫：epoch 不等或非 NORMAL → FROZEN，禁止调用交易接口。"""
        fence = self.read_fence()
        if fence is None or fence["emergency_state"] != FENCE_NORMAL or int(fence["emergency_epoch"]) != int(grant_epoch):
            raise FenceRejected("fence changed before submit — freeze, do not call MT")

    def recover_after_call_attempt(self, ticket, client_intent_id):
        """调用授权已提交但结果不明（崩溃恢复）：只返回对账所需证据，绝不自动重发（P0-A2/A3）。"""
        intent = self.repo.restore_submit_intent(self.batch_id, self.terminal_id, ticket)
        mapping = self.db.query_one(
            "SELECT terminal_request_id, order_ticket FROM intent_terminal_result_map "
            "WHERE terminal_id=? AND client_intent_id=?", (self.terminal_id, client_intent_id))
        verdict = "IN_FLIGHT_RECONCILING"
        if mapping is not None:
            verdict = "HAS_TERMINAL_RESULT"   # 有映射→只恢复对账，不再调用交易接口
        elif intent and int(intent["call_attempted"]) == 1:
            verdict = "IN_FLIGHT_RECONCILING"  # 授权已消耗但无结果→UNKNOWN，禁止重发
        elif intent and int(intent["call_attempted"]) == 0:
            verdict = "NO_CALL_AUTHORIZATION"  # 未获授权→不得调用
        as_dict = lambda r: {k: r[k] for k in r.keys()} if r is not None else None
        return {"verdict": verdict, "intent": as_dict(intent),
                "terminal_result": as_dict(mapping)}

    def lease_version_of(self, ticket) -> int:
        row = self.db.query_one(
            "SELECT lease_version FROM position_close_leases WHERE terminal_id=? AND position_ticket=?",
            (self.terminal_id, ticket))
        return int(row["lease_version"])

    def ticket_state(self, ticket):
        return self.db.query_one(
            "SELECT * FROM batch_close_tickets WHERE batch_id=? AND terminal_id=? AND position_ticket=?",
            (self.batch_id, self.terminal_id, ticket))
