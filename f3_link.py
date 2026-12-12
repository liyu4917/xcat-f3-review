# -*- coding: utf-8 -*-
"""
F3 联调 · worker 侧编排（DB 权威 + F2 共享内存通道）

把 F1（三阶段 DB 权威）、F2（共享内存 CMD/ACK 通道）、F3（EA 侧执行）在
"真实跨进程共享内存" 上接成一条链。边界与动机见 F3_联调测试报告.md。

关键设计决策（真机可行性与安全语义）：
  F0 §7.1 画的是 EA 主动向 worker 发 SUBMIT_INTENT_REQ / MARK_CALL_ATTEMPTED_REQ，
  经 app.ipc 管道。但 MQL5 EA 讲不了 Python 的 multiprocessing AF_PIPE+authkey
  协议；真机上 EA 与 worker 之间唯一可行的通道就是 F2 共享内存（单写者约束）。
  故本联调采用 **worker 主导** 的等价实现：
    - EA 在 ACK_PERSISTED 里上报每 ticket 的 client_intent_id（EA 生成，P0-A1）；
    - worker 用该 id 在 DB 上跑 submit_intent + mark_call_attempted 两步条件事务
      （DB 仍是唯一权威；fence/六元/grant_state/call_attempted 校验一行不少）；
    - 两步都成功 → worker 下发 CALL_AUTHORIZED 命令（共享内存），EA 才 OrderSendAsync；
    - 任一步失败 → 不下发授权、EA 冻结、绝不下单（fail-closed）。
  安全不变量（EA 生成 intent / 两步条件事务 / fence 竞争 / 一次性授权 / 未授权不下单）
  全部保留；仅 REQ 方向由共享内存单写者约束决定。此等价映射列入报告待 GPT 复核。

本模块：
  - BatchLinkController：一个批次的状态机，驱动 prepare→CMD→ACK→两步→授权→RESULT→对账
  - 只操作 F2 专用三块对象（Global\\XCATCross_Batch*_v1），不碰快车道 v1
  - 真实下单 executor 由注入（模拟回环 / 真机 MQL5 EA 经 ACK 回报），本模块不直接调 MT5
"""
from __future__ import annotations

import time
import uuid
from dataclasses import dataclass, field
from typing import Callable, Optional

from f1_db import (
    Database, Repo, FenceRejected, CallAttemptRejected, StaleLeaseRejected,
    FENCE_NORMAL, LS_EXECUTE_GRANTED,
)
from f1_handoff import BatchHandoff
from f2_shm_channel import (
    BatchChannel, CommandWriter, AckReader, ShmError, NotReady, StaleResult,
    ChecksumMismatch, TornRead,
)
from xc_batch_shm import (
    CMD_EXECUTE_BATCH, CMD_GRANT, CMD_REVOKE, CMD_EMERGENCY_NOTICE,
    ACK_PERSISTED, ACK_GRANTED, ACK_RESULT, ACK_FENCE_REJECT,
    SUBMIT_INTENT_GRANTED, CALL_ATTEMPT_GRANTED,
)

# ---- F3 协议增补（GPT 方案 C 整改，见 F3_协议增补_CallAuthRequest.md）----
# command_type: 7=CALL_AUTHORIZED(worker->EA), 8=CALL_AUTH_REJECTED(worker->EA)
# ack_type:     11=CALL_AUTH_REQUEST(EA->worker)
# 三值均已在 F3_协议增补 中定义；冻结枚举文件 1..6 / 1..10 保持不变。
CMD_CALL_AUTHORIZED = 7
CMD_CALL_AUTH_REJECTED = 8
ACK_CALL_AUTH_REQUEST = 11


class LinkError(Exception):
    """联调协议违规 / fail-closed。"""


class LinkTimeout(LinkError):
    """等待 EA ACK 超时。"""


class AckMismatch(LinkError):
    """ACK 内容与期望批次/票据不符。"""


@dataclass
class TicketIntent:
    ticket: int
    identifier: int
    client_intent_id: str
    lease_version: int
    grant_seq: int
    grant_epoch: int


@dataclass
class LinkResult:
    batch_id: str
    acks: list[dict] = field(default_factory=list)
    intents: list[TicketIntent] = field(default_factory=list)
    intents_submitted: bool = False      # SUBMIT_INTENT 已登记（不消耗调用权）
    auth_request: Optional[dict] = None  # EA 在临界点发来的 CALL_AUTH_REQUEST
    two_step_ok: bool = False            # mark_call_attempted 已在请求后裁决成功
    authorized: bool = False
    result_ack: Optional[dict] = None
    reconciled: bool = False
    rejected: bool = False               # 收到 CALL_AUTH_REJECTED（fail-closed）
    recovery: Optional[dict] = None      # 崩溃恢复对账证据（不重发）


class BatchLinkController:
    """单批次联调控制器。

    channel: F2 BatchChannel（真实 WindowsBackend 或测试用 MemoryBackend）
    db/repo: F1 权威 DB
    targets: [{ticket, identifier, mapping_id, symbol, side, volume, step, units, remaining_units}]
    """

    def __init__(self, channel: BatchChannel, db: Database, repo: Repo,
                 batch_id: str, terminal_id: str, owner_id: str,
                 targets: list[dict], clock=lambda: int(time.time() * 1000)):
        self.ch = channel
        self.db = db
        self.repo = repo
        self.batch_id = batch_id
        self.tid = terminal_id
        self.owner = owner_id
        self.targets = targets
        self.clock = clock
        self.handoff = BatchHandoff(repo, batch_id, terminal_id, owner_id,
                                    source_id="f3-link-test", master_login=0,
                                    source_epoch="f3-link", clock=clock)
        self.result = LinkResult(batch_id=batch_id)
        self._cw = CommandWriter(channel.backend, channel.cmd_region, channel.event)
        self._ar = AckReader(channel.ack_region)

    # ---------------------------------------------------------------- ACK 等待
    def _wait_ack(self, ack_type, timeout_s: float = 8.0,
                  min_seq: int = 0) -> dict:
        """轮询 ACK 区，等指定 ack_type（int 或 int 集合）且 result_seq>min_seq、batch_id 匹配的帧。
        checksum/torn/stale 异常按 §6.2 丢弃重试（真实通道可能出现瞬时撕裂）。

        GPT 复核补充：ACK 是单 slot，EA 连续写两帧（如 GRANTED 后紧接 CALL_AUTH_REQUEST）时，
        慢读者会看到后帧覆盖前帧。故允许接受"等价回执集合"——例如 GRANT 阶段接受
        ACK_GRANTED 或 ACK_CALL_AUTH_REQUEST（后者携带 grant_seq/epoch/lease，本身就是 EA
        已消费 GRANT 且到达临界点的证明）。这是"消息可能被覆盖，不能只靠 seq 判断送达"的防御。
        """
        wanted = set(ack_type) if isinstance(ack_type, (list, tuple, set)) else {ack_type}
        deadline = time.monotonic() + timeout_s
        seen_issues = []
        while time.monotonic() < deadline:
            try:
                ack = self._ar.read()
            except (ChecksumMismatch, TornRead, StaleResult, NotReady) as ex:
                seen_issues.append(type(ex).__name__)
                time.sleep(0.02)
                continue
            if ack is None:
                time.sleep(0.02)
                continue
            self.result.acks.append(ack)
            if ack["ack_type"] not in wanted:
                continue
            if ack.get("batch_id") and ack["batch_id"] != self.batch_id:
                continue
            return ack
        raise LinkTimeout(f"等待 ack_type={wanted} 超时 ({timeout_s}s); "
                          f"issues={set(seen_issues)}; got={[a['ack_type'] for a in self.result.acks]}")

    # ---------------------------------------------------------------- 工具
    @staticmethod
    def _full_ticket(t: dict) -> dict:
        """把任意 ticket 标识补齐为 CommandWriter 所需的完整字段（GRANT/AUTHORIZED 只关心 id）。"""
        return {
            "position_ticket": int(t.get("position_ticket", t.get("ticket", 0))),
            "position_identifier": int(t.get("position_identifier", t.get("identifier", 0))),
            "mapping_id": int(t.get("mapping_id", 0)),
            "side": int(t.get("side", 0)),
            "volume": float(t.get("volume", 0.0)),
            "snapshot_version": int(t.get("snapshot_version", 1)),
            "volume_step": float(t.get("volume_step", t.get("step", 0.01))),
            "symbol": t.get("symbol", "ETHUSD"),
        }

    # ---------------------------------------------------------------- 阶段 0：DB 仲裁
    def prepare(self) -> None:
        """批次仲裁 + 冻结快照（单事务，RESERVED→HANDED_OFF）。"""
        res = self.handoff.prepare(self.targets)
        skipped = [r.ticket for r in res if r.skipped]
        if skipped:
            raise LinkError(f"prepare 出现 CONFLICT_SKIP: {skipped}（联调要求全通过）")

    # ---------------------------------------------------------------- 阶段 1：EXECUTE_BATCH → ACK_PERSISTED
    def send_execute_and_collect_intents(self, timeout_s: float = 8.0) -> None:
        tickets = [self._full_ticket({
            "position_ticket": t["ticket"],
            "position_identifier": t["identifier"],
            "mapping_id": t["mapping_id"],
            "side": 0 if t["side"] == "BUY" else 1,
            "volume": t["volume"],
            "snapshot_version": t.get("snapshot_version", 1),
            "volume_step": t["step"],
            "symbol": t["symbol"],
        }) for t in self.targets]
        lv = self.handoff.lease_version_of(self.targets[0]["ticket"])
        self._cw.write(command_type=CMD_EXECUTE_BATCH, batch_id=self.batch_id,
                       tickets=tickets, lease_version=lv, now_ms=self.clock())
        ack = self._wait_ack(ACK_PERSISTED, timeout_s)
        if ack["item_count"] != len(self.targets):
            raise AckMismatch(f"ACK_PERSISTED item_count={ack['item_count']} != {len(self.targets)}")
        by_ticket = {}
        for it in ack["items"]:
            by_ticket[int(it["position_ticket"])] = it
        for t in self.targets:
            tk = int(t["ticket"])
            it = by_ticket.get(tk)
            if it is None:
                raise AckMismatch(f"ACK_PERSISTED 缺 ticket={tk}")
            cid = it.get("client_intent_id", "")
            if not cid or len(cid) < 8:
                raise AckMismatch(f"ticket={tk} client_intent_id 无效: {cid!r}")
            self.result.intents.append(TicketIntent(
                ticket=tk, identifier=int(t["identifier"]), client_intent_id=cid,
                lease_version=int(it.get("lease_version", lv)), grant_seq=0, grant_epoch=0))
        # HANDED_OFF → PREPARED（DB）
        for t in self.targets:
            self.handoff.ack_persisted(int(t["ticket"]))

    # ---------------------------------------------------------------- 阶段 2/3：commit + GRANT
    def commit_and_grant(self, timeout_s: float = 8.0) -> None:
        seqs = self.handoff.commit_all()
        epochs = {}
        for t in self.targets:
            tk = int(t["ticket"])
            epochs[tk] = self.handoff.issue_grant(tk, seqs[tk])
        lv = self.handoff.lease_version_of(self.targets[0]["ticket"])
        tickets = [self._full_ticket({
            "position_ticket": t["ticket"],
            "position_identifier": t["identifier"],
            "side": 0 if t["side"] == "BUY" else 1,
            "volume": t["volume"], "symbol": t["symbol"],
        }) for t in self.targets]
        self._cw.write(command_type=CMD_GRANT, batch_id=self.batch_id,
                       tickets=tickets, lease_version=lv,
                       grant_seq=max(seqs.values()),
                       emergency_epoch=max(epochs.values()), now_ms=self.clock())
        # 回填每个 ticket 的 grant_seq/epoch（都来自 DB 权威，ACK 只做 fence 回执核对）
        for ti in self.result.intents:
            ti.grant_seq = seqs[ti.ticket]
            ti.grant_epoch = epochs[ti.ticket]
        # 接受 ACK_GRANTED 或提前到达的 ACK_CALL_AUTH_REQUEST（单 slot 覆盖防御）：
        # 后者携带 grant_seq/epoch/lease，是 EA 已消费 GRANT 并到达临界点的更强证明。
        ack = self._wait_ack((ACK_GRANTED, ACK_CALL_AUTH_REQUEST), timeout_s)
        if ack["ack_type"] == ACK_GRANTED:
            for it in ack["items"]:
                if int(it.get("fence_epoch_checked", 0)) != max(epochs.values()):
                    raise AckMismatch(f"EA fence_epoch_checked != DB grant epoch")
        else:
            # 请求提前到达（GRANTED 帧被覆盖），缓存起来供 await_call_auth_request 直接使用
            self.result.auth_request = ack

    # ---------------------------------------------------------------- 阶段 4：SUBMIT_INTENT（提前登记，不消耗调用权）
    def submit_intents(self) -> None:
        """登记 intent（call_attempted=0）。可在 EA 到临界点之前做——登记不消耗调用权，不产生 TOCTOU。
        GPT 方案 C：调用权的消耗必须等 EA 临界点请求后再裁决。"""
        for ti in self.result.intents:
            self.handoff.submit_intent(ti.ticket, ti.client_intent_id,
                                       ti.grant_seq, ti.grant_epoch)
        self.result.intents_submitted = True

    # ---------------------------------------------------------------- 阶段 5a：等 EA 在临界点发来的 CALL_AUTH_REQUEST
    def await_call_auth_request(self, timeout_s: float = 8.0) -> dict:
        """等 EA 在即将调用交易接口时写入的 ack_type=11 请求。
        该请求是 EA '我已到临界点，请裁决调用权' 的声明——授权事务开始的时机由 EA 决定（GPT 方案 C 核心）。"""
        # 先查本次已缓存的 ACK（可能 _wait_ack  predecessors 已读到）
        for ack in self.result.acks:
            if ack.get("ack_type") == ACK_CALL_AUTH_REQUEST and ack.get("batch_id") == self.batch_id:
                self.result.auth_request = ack
                return ack
        ack = self._wait_ack(ACK_CALL_AUTH_REQUEST, timeout_s)
        self.result.auth_request = ack
        return ack

    # ---------------------------------------------------------------- 阶段 5b：请求后最终裁决（worker 权威，BEGIN IMMEDIATE）
    def authorize_on_request(self) -> None:
        """收到 EA 临界点请求后，才在 DB 事务中消耗调用权。
        mark_intent_call_attempted 在单个 BEGIN IMMEDIATE 内重校验 fence/epoch/六元/GRANT/intent 并
        条件更新 call_attempted 0->1，与 EMERGENCY 同一把锁竞争、先提交者赢（F0 §5.4，GPT 方案 C）。
        """
        req = self.result.auth_request
        if req is None:
            raise LinkError("未收到 EA 的 CALL_AUTH_REQUEST，禁止裁决调用权")
        by_ticket = {int(it["position_ticket"]): it for it in req["items"]}
        if len(by_ticket) != len(self.result.intents):
            raise AckMismatch(f"CALL_AUTH_REQUEST item 数不符: {len(by_ticket)} != {len(self.result.intents)}")
        # GRANT header 的 grant_seq/emergency_epoch 是终端级单值（=max），EA 持久化的是该单值；
        # 请求/授权核验统一用这两个批次级值（不是 per-ticket 的 commit_seq）。
        batch_grant_seq = max(ti.grant_seq for ti in self.result.intents)
        batch_epoch = max(ti.grant_epoch for ti in self.result.intents)
        # 逐条核验请求携带的绑定字段与 EA 在 ACK_PERSISTED 上报的 intent、DB GRANT 完全一致
        for ti in self.result.intents:
            it = by_ticket.get(ti.ticket)
            if it is None:
                raise AckMismatch(f"CALL_AUTH_REQUEST 缺 ticket={ti.ticket}")
            if str(it.get("client_intent_id", "")) != ti.client_intent_id:
                raise AckMismatch(f"ticket={ti.ticket} client_intent_id 与上报不一致（拒绝裁决）")
            if int(it.get("grant_seq", -1)) != batch_grant_seq:
                raise AckMismatch(f"ticket={ti.ticket} grant_seq 不一致")
            if int(it.get("fence_epoch_checked", -1)) != batch_epoch:
                raise AckMismatch(f"ticket={ti.ticket} emergency_epoch 不一致")
            if int(it.get("lease_version", -1)) != ti.lease_version:
                raise AckMismatch(f"ticket={ti.ticket} lease_version 不一致")
        # 关键：此刻才消耗调用权（此前 worker 不提前消耗）
        for ti in self.result.intents:
            self.handoff.emergency_check_before_submit(ti.ticket, ti.client_intent_id, ti.grant_epoch)
            self.handoff.mark_call_attempted(ti.ticket, ti.client_intent_id,
                                             ti.grant_seq, ti.grant_epoch)
        for ti in self.result.intents:
            if not self.repo.assert_call_authorized(self.batch_id, self.tid,
                                                    ti.ticket, ti.client_intent_id):
                raise LinkError(f"ticket={ti.ticket} 未获调用授权，禁止下发下单命令")
        self.result.two_step_ok = True

    def _raise_call_auth_rejected(self) -> None:
        """DB 裁决拒绝：下发 CALL_AUTH_REJECTED，EA 不下单。"""
        self.result.rejected = True
        self._cw.write(command_type=CMD_CALL_AUTH_REJECTED, batch_id=self.batch_id,
                       tickets=[], now_ms=self.clock())

    # ---------------------------------------------------------------- 阶段 6：下发授权命令 → EA 下单
    def authorize_and_get_result(self, timeout_s: float = 8.0) -> dict:
        """裁决成功后下发 CALL_AUTHORIZED（携带完整绑定字段），EA 逐条核验后才 OrderSendAsync。"""
        if not self.result.two_step_ok:
            raise LinkError("调用权未裁决成功，禁止下发 CALL_AUTHORIZED")
        # XCBatchTicket 结构无 client_intent_id/grant_seq/epoch 字段：绑定字段只放 header，
        # EA 按 ticket 从本地持久化 intent 取 cid（真机 MQL5 EA 同口径）。
        tickets = [
            self._full_ticket({"position_ticket": ti.ticket, "position_identifier": ti.identifier})
            for ti in self.result.intents
        ]
        # 绑定字段放 header（与 GRANT 同口径）：lease_version/grant_seq/emergency_epoch
        self._cw.write(command_type=CMD_CALL_AUTHORIZED, batch_id=self.batch_id,
                       tickets=tickets, lease_version=self.result.intents[0].lease_version,
                       grant_seq=max(ti.grant_seq for ti in self.result.intents),
                       emergency_epoch=max(ti.grant_epoch for ti in self.result.intents),
                       now_ms=self.clock())
        ack = self._wait_ack(ACK_RESULT, timeout_s)
        self.result.authorized = True
        self.result.result_ack = ack
        # 落 client_intent_id → terminal_request_id 映射（terminal_request_id 来自 EA 的 MqlTradeResult.request_id）
        for it in ack["items"]:
            cid = it.get("client_intent_id", "")
            tri = int(it.get("terminal_request_id", 0))
            if not cid or tri == 0:
                continue
            self.repo.record_terminal_result(cid, tri, int(it.get("submit_result", 0)),
                                             int(it.get("submit_retcode", 0)),
                                             terminal_id=self.tid, batch_id=self.batch_id)
        return ack

    # ---------------------------------------------------------------- 一步到位（顺序编排，供 test/真机）
    def two_step_authorize(self, timeout_s: float = 8.0) -> None:
        """方案 C 全流程：登记 intent -> 等 EA 临界点请求 -> 请求后裁决调用权。
        注意：本方法不再主动消耗调用权；调用权只在收到 CALL_AUTH_REQUEST 后消耗。"""
        self.submit_intents()
        self.await_call_auth_request(timeout_s)
        self.authorize_on_request()

    # ---------------------------------------------------------------- 崩溃恢复（只核对，不重发）
    def recover_no_resend(self) -> list[dict]:
        """授权已提交但结果不明时的恢复：对每张 intent 取 IN_FLIGHT/HAS_RESULT 证据，绝不重新授权/下单。"""
        out = []
        for ti in self.result.intents:
            out.append(self.handoff.recover_after_call_attempt(ti.ticket, ti.client_intent_id))
        self.result.recovery = out
        return out

    # ---------------------------------------------------------------- 阶段 7：对账（复用 F4）
    def reconcile(self, deals_by_ticket: dict[int, list[dict]],
                  snapshots: dict[int, object]) -> list:
        from f4_reconcile import Reconciler, DealEvidence
        rec = Reconciler(self.db, self.repo)
        for ti in self.result.intents:
            for d in deals_by_ticket.get(ti.ticket, []):
                ev = DealEvidence(
                    deal_ticket=int(d["deal_ticket"]),
                    deal_time_msc=int(d.get("deal_time_msc", 0)),
                    deal_entry=int(d.get("deal_entry", 1)),
                    deal_type=int(d.get("deal_type", 1)),
                    deal_volume=float(d.get("deal_volume", 0)),
                    deal_volume_units=int(d.get("deal_volume_units", 0)),
                    deal_position_id=int(d.get("deal_position_id", ti.ticket)),
                    terminal_request_id=int(d.get("terminal_request_id", 0)),
                    order_ticket=d.get("order_ticket"),
                )
                rec.record_deal(self.batch_id, self.tid, ti.ticket, ev)
        verdicts = rec.reconcile_batch(self.batch_id, self.tid, snapshots)
        self.result.reconciled = all(v.action == "RECONCILED" for v in verdicts)
        return verdicts

    # ---------------------------------------------------------------- 急停路径
    def emergency(self, timeout_s: float = 8.0) -> dict:
        """围栏升级 + 下发 EMERGENCY_NOTICE，EA 应回 FENCE_REJECT 并冻结。"""
        self.repo.bump_emergency_fence(self.tid)
        self._cw.write(command_type=CMD_EMERGENCY_NOTICE, batch_id=self.batch_id,
                       tickets=[], now_ms=self.clock())
        return self._wait_ack(ACK_FENCE_REJECT, timeout_s)

    def revoke(self) -> None:
        self._cw.write(command_type=CMD_REVOKE, batch_id=self.batch_id,
                       tickets=[], now_ms=self.clock())
