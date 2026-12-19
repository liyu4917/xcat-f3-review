# -*- coding: utf-8 -*-
"""
F4 · 对账恢复模块（F0 §7.1 / §9 / §15）

职责（严格按 F0 冻结语义，全部 fail-closed）：
  1. 六维 deal 归因（§9.1）：client_intent_id → terminal_request_id → order_ticket
     → deal_ticket，只统计能归因到本批 client_intent_id 的成交；comment 不作主证据。
  2. 历史基线过滤（§9.2）：只算 deal_ticket > baseline_deal_ticket 且归因本批的成交，
     本批前的历史成交绝不累计；基线从 batch_close_tickets 直接读取（重启不重算）。
  3. 完成判定（§9.3）：累计 deal_volume_units ≥ target_volume_units 且终端持仓为空
     → RECONCILED；不足/持仓剩余 → UNKNOWN，记 remaining_units，不自动重发。
  4. 外部成交隔离（§9.4）：普通 Python CLOSE/手动/其他 EA 成交写 external_close_events，
     VERIFIED 计入外部量、AMBIGUOUS 进对账不猜测，绝不伪装成本批 CLOSED_BY_BATCH。
  5. 五态 final_state（§9.4）：CLOSED_BY_BATCH / PARTIALLY_CLOSED_BY_BATCH /
     CLOSED_EXTERNALLY / PARTIALLY_REDUCED_EXTERNALLY / UNKNOWN。
  6. 崩溃恢复编排（§7.1）：按 client_intent_id 查持久化证据——
     HAS_TERMINAL_RESULT 只恢复对账不再调用交易接口；
     IN_FLIGHT_RECONCILING 只查询核对、禁止重发；
     NO_CALL_AUTHORIZATION 不得调用。同一 client_intent_id 调用次数 ≤1。

边界：
  - 本模块只做「查询 + 判定 + 落证据/状态」，绝不调用 OrderSendAsync 或任何交易接口。
  - 复用 F1 的 Database/Repo 与全部表结构，不新增 DDL、不碰快车道 v1 映射。
  - 「终端持仓为空」由调用方以 position_snapshot 参数注入（DB 无法直接读 MT5），
    未提供或过期一律按「无法核验」fail-closed → 不判 RECONCILED。
"""
from __future__ import annotations

import json
import os
from dataclasses import dataclass, field

from f1_db import (
    Database, Repo,
    BATCH_RECONCILED,
    IS_RECONCILED, IS_IN_FLIGHT, IS_CONFLICT,
    SS_NONE,
    LS_RELEASED, LS_FROZEN, LS_UNKNOWN, LS_SUBMITTED, LS_EXECUTE_GRANTED,
)

# ---- final_state 五态（§9.4）
FS_CLOSED_BY_BATCH = "CLOSED_BY_BATCH"
FS_PARTIAL_BY_BATCH = "PARTIALLY_CLOSED_BY_BATCH"
FS_CLOSED_EXTERNALLY = "CLOSED_EXTERNALLY"
FS_PARTIAL_EXTERNALLY = "PARTIALLY_REDUCED_EXTERNALLY"
FS_UNKNOWN = "UNKNOWN"

# ---- 外部成交关联状态（§9.4）
CORR_VERIFIED = "VERIFIED"
CORR_AMBIGUOUS = "AMBIGUOUS"

# ---- 归因来源（§9.1）
ATTR_ONTRADE = "ONTRADE"
ATTR_HISTORY = "HISTORY"
# PR-1A：EA NDJSON 直归因（主通道）。NDJSON 带 client_intent_id，不依赖 request_id 映射。
ATTR_EA_NDJSON = "EA_NDJSON"
# EA NDJSON schema 版本（对应 mq5 DEALS_EVIDENCE_SCHEMA）
EA_EVIDENCE_SCHEMA = 1
# 默认值；真机由 worker 配置注入具体路径（终端隔离，绝不共用固定文件）
DEFAULT_DEAL_EVIDENCE_FILE = "xcat_f3_deal_evidence.ndjson"


@dataclass
class DealEvidenceRecord:
    """EA NDJSON 一条成交证据（已从 JSON 解析并校验，作为 F4 主归因输入）。"""
    batch: str
    intent: str
    ticket: int
    identifier: int
    posid: int
    deal: int
    order: int
    time_msc: int
    entry: int
    type: int
    volume: float
    schema: int
    # PR-1E：该记录在 NDJSON 文件中的"行尾字节偏移"（相对文件起点，绝对位置）。
    # 调用方只有在把这条证据成功入账/拒收审计后, 才允许把消费游标推进到此值——
    # 保证"证据先落库、游标后推进", 杜绝崩溃/入库异常导致证据被永久跳过。
    end_offset: int = 0


def load_deal_evidence(batch_id: str, path: str, offset: int = 0,
                       terminal_id: str = "") -> tuple[list[DealEvidenceRecord], int, list[dict]]:
    """读取 EA append-only NDJSON 成交证据（PR-1A 主归因入口）。

    返回 (records, new_offset, rejected)：
      - records：通过字段校验、属于 batch_id 的证据（按出现顺序）。
      - new_offset：本次安全读到的字节位置（最后一个完整行的结尾）；调用方持久化，
        下轮从此处续读。末尾未换行的半行不计入、不推进, 下轮补齐后再读。
      - rejected：被拒的完整行（schema/batch/字段缺失/JSON 坏）含原因，不猜测不入库。

    PR-1D 半行保护（GPT P0）：
      - 只处理以换行符(\\n)结束的完整记录；文件末尾无换行的残段保留 offset, 下轮重读。
      - 完整但 JSON 非法 → rejected（该行已终结, 不会变完整, 可安全推进）。
      - 文件被截断/重建（当前 size < offset）→ 从头重读, 不盲目从旧 offset 继续。
      - offset 只推进到最后一个完整行的字节边界, 绝不把"读到文件末尾"当完成位置。

    其余安全边界：
      - 只认 batch_id 完全匹配的行；其他批次行不读、不推进、不误归因。
      - intent/ticket/identifier/deal 任一缺失或非法 → rejected，不静默跳过。
      - 去重由 DB 的 UNIQUE(terminal_id, deal_ticket) 兜底，这里不去重。
    """
    records: list[DealEvidenceRecord] = []
    rejected: list[dict] = []
    if not path or not os.path.exists(path):
        return records, offset, []
    try:
        with open(path, "rb") as fh:
            fh.seek(0, os.SEEK_END)
            file_size = fh.tell()
            # 截断/重建检测：offset 超过当前文件大小 → 从头重读（不能用旧游标继续）。
            base = offset if offset <= file_size else 0
            fh.seek(base)
            tail = fh.read()
    except OSError as exc:
        rejected.append({"reason": f"file read error: {exc}", "offset": offset})
        return records, offset, rejected

    # 只处理以 \n 结尾的完整行；末尾无换行的半行残段保留, 不解析、不推进其 offset。
    # splitlines(keepends=True) 保留行尾分隔符, 便于精确计算字节边界。
    lines = tail.decode("utf-8", errors="replace").splitlines(keepends=True)
    consumed = 0                       # 自 base 起已完整消费的字节数
    safe_offset = base                 # 推进游标始终以 base 为唯一基准
    for lineno, raw_line in enumerate(lines, start=1):
        # 末尾无 '\n' 的残段 = EA 正在写入的半行 → 停止, 保留其起始 offset, 下轮补齐再读
        if not raw_line.endswith("\n"):
            break
        consumed += len(raw_line.encode("utf-8"))
        safe_offset = base + consumed  # 每处理一个完整行, 游标越过它
        line = raw_line.strip()
        if not line:
            continue
        try:
            o = json.loads(line)
        except (ValueError, TypeError) as exc:
            rejected.append({"reason": f"bad json: {exc}", "line": lineno,
                             "raw": line[:200], "offset": safe_offset})
            continue
        if int(o.get("schema", -1)) != EA_EVIDENCE_SCHEMA:
            rejected.append({"reason": f"schema mismatch: {o.get('schema')}", "line": lineno,
                             "offset": safe_offset})
            continue
        if str(o.get("batch", "")) != batch_id:
            # 其他批次（含上一批迟到 deal）不归本批；行已完整读到, 游标必须越过它否则永久卡行
            continue
        try:
            rec = DealEvidenceRecord(
                batch=str(o["batch"]),
                intent=str(o["intent"]),
                ticket=int(o["ticket"]),
                identifier=int(o["identifier"]),
                posid=int(o["posid"]),
                deal=int(o["deal"]),
                order=int(o.get("order", 0)),
                time_msc=int(o.get("time_msc", 0)),
                entry=int(o.get("entry", 1)),
                type=int(o.get("type", 1)),
                volume=float(o.get("volume", 0.0)),
                schema=int(o["schema"]),
                end_offset=safe_offset,  # PR-1E：本记录行尾字节位置, 供原子消费游标使用
            )
        except (KeyError, ValueError, TypeError) as exc:
            rejected.append({"reason": f"missing/invalid field: {exc}", "line": lineno,
                             "raw": line[:200], "offset": safe_offset})
            continue
        # 身份自洽：identifier 与 posid 必须一致（都等于 DEAL_POSITION_ID），
        # intent 必须有效，deal/ticket 必须 >0。否则拒绝，不猜测。
        if rec.identifier != rec.posid:
            rejected.append({"reason": "identifier != posid", "line": lineno,
                             "rec": vars(rec), "offset": safe_offset})
            continue
        if not rec.intent or len(rec.intent) < 8 or rec.deal <= 0 or rec.ticket <= 0:
            rejected.append({"reason": "intent/deal/ticket invalid", "line": lineno,
                             "rec": vars(rec), "offset": safe_offset})
            continue
        records.append(rec)
    return records, safe_offset, rejected


class ReconcileError(Exception):
    """对账协议违规/证据不足，fail-closed。"""


class NoEvidenceError(ReconcileError):
    """缺少可归因证据，禁止入账。"""


@dataclass
class DealEvidence:
    """终端回报的一笔 deal 证据（由调用方从 OnTradeTransaction/HISTORY 采集后注入）。"""
    deal_ticket: int
    deal_time_msc: int
    deal_entry: int
    deal_type: int
    deal_volume: float
    deal_volume_units: int
    deal_position_id: int
    terminal_request_id: int
    order_ticket: int | None = None
    raw_result: str | None = None
    attribution_source: str = ATTR_ONTRADE


@dataclass
class ExternalEvidence:
    """外部成交证据（Python CLOSE/手动/其他 EA）。"""
    deal_ticket: int | None
    deal_volume_units: int
    source: str
    observed_at: int
    external_request_id: str | None = None
    order_ticket: int | None = None
    correlation_status: str = CORR_VERIFIED


@dataclass
class PositionSnapshot:
    """终端持仓快照（DB 无法直读 MT5，由调用方注入）。"""
    observed_at_ms: int
    position_ticket: int
    remaining_units: int
    max_age_ms: int = 5_000
    now_ms: int = 0

    def fresh(self) -> bool:
        if self.now_ms <= 0:
            return False  # 无时钟无法判时效 → fail-closed
        return 0 <= (self.now_ms - self.observed_at_ms) <= self.max_age_ms


@dataclass
class ReconcileVerdict:
    """单个 ticket 的对账结论。"""
    batch_id: str
    terminal_id: str
    ticket: int
    client_intent_id: str | None
    final_state: str
    filled_units: int
    external_units: int
    remaining_units: int
    target_units: int
    deal_count: int
    action: str          # RECONCILED / KEEP_UNKNOWN / NO_EVIDENCE
    reason: str = ""


class Reconciler:
    """F4 对账恢复编排器：只查询/判定/落证据与状态，绝不下单。"""

    def __init__(self, db: Database, repo: Repo | None = None):
        self.db = db
        self.repo = repo if repo is not None else Repo(db)

    # ------------------------------------------------------------------ 基础查询
    def _ticket(self, batch_id, terminal_id, ticket):
        row = self.db.query_one(
            "SELECT * FROM batch_close_tickets "
            "WHERE batch_id=? AND terminal_id=? AND position_ticket=?",
            (batch_id, terminal_id, ticket))
        if row is None:
            raise ReconcileError(f"ticket not found: {batch_id}/{terminal_id}/{ticket}")
        return row

    def _intent_for(self, batch_id, terminal_id, ticket):
        return self.db.query_one(
            "SELECT * FROM batch_close_submit_intents "
            "WHERE batch_id=? AND terminal_id=? AND position_ticket=?",
            (batch_id, terminal_id, ticket))

    def _mapping(self, terminal_id, client_intent_id):
        """client_intent_id → terminal_request_id → order_ticket（§9.1）。"""
        return self.db.query_one(
            "SELECT terminal_request_id, order_ticket FROM intent_terminal_result_map "
            "WHERE terminal_id=? AND client_intent_id=?", (terminal_id, client_intent_id))

    # ------------------------------------------------------------------ 六维归因入账
    def record_deal(self, batch_id, terminal_id, ticket, ev: DealEvidence,
                    client_intent_id: str | None = None,
                    attribution_source: str | None = None) -> str:
        """把一笔终端 deal 归因入账；校验身份 + 历史基线，证据不足则拒。

        PR-1A 主归因：EA NDJSON 直接带 client_intent_id → 不依赖 request_id 映射。
          - attribution_source=EA_NDJSON 且 client_intent_id 与本批 ticket 的
            submit intent 完全一致 → 直接归因（request_id 只做交叉校验：
            有映射时必须一致；无映射时允许，因异步 deal 常反查不到 request_id）。
          - 其它来源（MT5 HISTORY/ONTRADE）仍走原 request_id 映射铁律。
        返回 INSERTED/UPDATED。
        """
        t = self._ticket(batch_id, terminal_id, ticket)
        intent = self._intent_for(batch_id, terminal_id, ticket)
        if intent is None:
            raise NoEvidenceError("no submit intent — cannot attribute deal to this batch")

        cid_db = intent["client_intent_id"]
        source = attribution_source or ev.attribution_source
        is_ndjson = (source == ATTR_EA_NDJSON)

        if is_ndjson:
            # 主通道：NDJSON 的 intent 必须精确命中本批 ticket 的 submit intent。
            if not client_intent_id or str(client_intent_id) != str(cid_db):
                raise NoEvidenceError(
                    f"NDJSON client_intent_id {client_intent_id!r} != batch intent "
                    f"{cid_db!r} — refuse attribution")
            # NDJSON 的 identifier/posid 必须与冻结快照同源（不能只靠 request_id）。
            ident = int(t["position_identifier"])
            if int(ev.deal_position_id) != ident:
                raise NoEvidenceError(
                    f"NDJSON deal_position_id {ev.deal_position_id} != frozen identifier "
                    f"{ident} — refuse attribution")
            cid = str(cid_db)
            mapping = self._mapping(terminal_id, cid)
            # request_id 仅交叉校验：有映射则必须一致；无映射不拒绝（异步 deal 常态）。
            if mapping is not None and int(mapping["terminal_request_id"]) > 0 \
                    and int(ev.terminal_request_id) > 0 \
                    and int(mapping["terminal_request_id"]) != int(ev.terminal_request_id):
                raise NoEvidenceError(
                    f"NDJSON request_id {ev.terminal_request_id} conflicts with mapped "
                    f"{mapping['terminal_request_id']} — fail-closed")
        else:
            cid = str(cid_db)
            mapping = self._mapping(terminal_id, cid)
            # 备用通道铁律：terminal_request_id 必须能通过持久化映射回溯到本批 intent。
            if mapping is None or int(mapping["terminal_request_id"]) != int(ev.terminal_request_id):
                raise NoEvidenceError(
                    f"terminal_request_id {ev.terminal_request_id} not mapped to any "
                    f"client_intent_id of this batch — refuse attribution")

        baseline = t["baseline_deal_ticket"]
        if baseline is not None and int(ev.deal_ticket) <= int(baseline):
            raise NoEvidenceError(
                f"deal_ticket {ev.deal_ticket} <= baseline {baseline} — historical deal, not this batch")

        # 身份锚点校验：deal 的 position_id 需与冻结快照同源；无法证明则拒绝（§9.1/§9.2）。
        ident = int(t["position_identifier"])
        if int(ev.deal_position_id) <= 0:
            raise NoEvidenceError("deal_position_id missing — cannot anchor identity")

        # order_ticket：优先 NDJSON/证据自带；否则回退映射；NDJSON 无映射时用 0
        # （NDJSON 的 order 字段本身即 DEAL_ORDER，可作交叉校验但不强求映射存在）。
        if ev.order_ticket is not None:
            order_ticket = int(ev.order_ticket)
        elif mapping is not None:
            order_ticket = int(mapping["order_ticket"] or 0)
        else:
            order_ticket = 0
        return self.repo.upsert_close_deal(
            batch_id, terminal_id, ident, ticket, cid,
            ev.terminal_request_id, order_ticket,
            ev.deal_ticket, ev.deal_time_msc, ev.deal_entry, ev.deal_type,
            ev.deal_volume, ev.deal_volume_units, ev.deal_position_id,
            int(t["lease_version"]), source)

    def record_external(self, terminal_id, ticket, ev: ExternalEvidence) -> str:
        """外部成交只写 external_close_events，绝不进 batch_close_deals。"""
        t0 = self.db.query_one(
            "SELECT position_identifier FROM batch_close_tickets WHERE terminal_id=? AND "
            "position_ticket=? ORDER BY updated_at_ms DESC LIMIT 1", (terminal_id, ticket))
        ident = int(t0["position_identifier"]) if t0 else 0
        return self.repo.upsert_external_close_event(
            terminal_id, ident, ticket, ev.source, ev.deal_ticket,
            ev.deal_volume_units, ev.observed_at, ev.correlation_status,
            ev.external_request_id, ev.order_ticket)

    # ------------------------------------------------------------------ 完成判定
    def _batch_deal_units(self, batch_id, terminal_id, ticket):
        """累计本批 deal 的 volume_units（已由 record_deal 过滤历史基线/外部）。"""
        rows = self.db.query(
            "SELECT deal_volume_units FROM batch_close_deals "
            "WHERE batch_id=? AND terminal_id=? AND position_ticket=?",
            (batch_id, terminal_id, ticket))
        return sum(int(r["deal_volume_units"]) for r in rows), len(rows)

    def _external_units(self, terminal_id, ticket):
        """VERIFIED 外部成交量（AMBIGUOUS 不计入，进对账不猜测）。"""
        rows = self.db.query(
            "SELECT deal_volume_units, correlation_status FROM external_close_events "
            "WHERE terminal_id=? AND position_ticket=?", (terminal_id, ticket))
        return sum(int(r["deal_volume_units"]) for r in rows
                   if r["correlation_status"] == CORR_VERIFIED)

    def reconcile_ticket(self, batch_id, terminal_id, ticket,
                         snapshot: PositionSnapshot | None) -> ReconcileVerdict:
        """对单个 ticket 做五态判定并落库；绝不自动重发。"""
        t = self._ticket(batch_id, terminal_id, ticket)
        intent = self._intent_for(batch_id, terminal_id, ticket)
        cid = intent["client_intent_id"] if intent else None

        filled, deal_count = self._batch_deal_units(batch_id, terminal_id, ticket)
        external = self._external_units(terminal_id, ticket)
        target = int(t["target_volume_units"])

        # 终端持仓：未提供/过期 → 无法核验 → fail-closed，不判 RECONCILED。
        if snapshot is None or not snapshot.fresh():
            self._set_unknown(batch_id, terminal_id, ticket, filled, external, target)
            return ReconcileVerdict(
                batch_id, terminal_id, ticket, cid, FS_UNKNOWN, filled, external,
                target - filled, target, deal_count, "KEEP_UNKNOWN",
                "position snapshot missing/stale — fail-closed, no reconciliation")

        remaining = int(snapshot.remaining_units)
        position_gone = (remaining == 0)
        remaining = max(0, min(remaining, max(0, target - filled)))

        # 归因不足且无外部证据 → UNKNOWN
        if filled == 0 and external == 0:
            self._set_unknown(batch_id, terminal_id, ticket, 0, 0, target)
            return ReconcileVerdict(
                batch_id, terminal_id, ticket, cid, FS_UNKNOWN, 0, 0,
                remaining, target, deal_count, "KEEP_UNKNOWN",
                "no attributed deal and no external evidence")

        if filled >= target and position_gone:
            final, action = FS_CLOSED_BY_BATCH, "RECONCILED"
        elif filled >= target and not position_gone:
            # 本批量达标但持仓仍在 → 不猜测，进对账
            final, action = FS_UNKNOWN, "KEEP_UNKNOWN"
        elif external >= target and position_gone:
            final, action = FS_CLOSED_EXTERNALLY, "RECONCILED"
        elif external > 0 and (filled + external) >= target and position_gone:
            final, action = FS_PARTIAL_EXTERNALLY, "RECONCILED"
        elif filled > 0 and not position_gone:
            final, action = FS_PARTIAL_BY_BATCH, "KEEP_UNKNOWN"
        else:
            final, action = FS_UNKNOWN, "KEEP_UNKNOWN"

        self._persist_verdict(batch_id, terminal_id, ticket, final, filled, external, remaining, action)
        return ReconcileVerdict(
            batch_id, terminal_id, ticket, cid, final, filled, external,
            remaining, target, deal_count, action,
            "attributed and snapshot verified" if action == "RECONCILED"
            else "insufficient evidence / residual position — keep unknown")

    def _set_unknown(self, batch_id, terminal_id, ticket, filled, external, target):
        self._persist_verdict(batch_id, terminal_id, ticket, FS_UNKNOWN, filled, external,
                              max(0, target - filled), "KEEP_UNKNOWN")

    def _persist_verdict(self, batch_id, terminal_id, ticket, final, filled, external, remaining, action):
        """落 final_state / filled_units / remaining_units；RECONCILED 时释放租约 + 收口意图。"""
        now = self.repo.clock()
        ticket_row = self._ticket(batch_id, terminal_id, ticket)
        with self.db.tx() as cur:
            cur.execute(
                "UPDATE batch_close_tickets SET final_state=?, filled_units=?, remaining_units=?, "
                "updated_at_ms=? WHERE batch_id=? AND terminal_id=? AND position_ticket=?",
                (final, filled, remaining, now, batch_id, terminal_id, ticket))
            if action == "RECONCILED":
                cur.execute(
                    "UPDATE batch_close_submit_intents SET intent_state=? "
                    "WHERE batch_id=? AND terminal_id=? AND position_ticket=?",
                    (IS_RECONCILED, batch_id, terminal_id, ticket))
                # R6: 仅 RECONCILED 才释放租约，且必须 batch_id+lease_version+
                # identifier 精确匹配、前置状态为 GRANTED/SUBMITTED。UNKNOWN/FROZEN
                # 保持冻结。同事务内条件更新，绝不放宽条件（下方函数）。
                self._release_reconciled_in_tx(
                    cur, batch_id, terminal_id, ticket, ticket_row, now,
                    IS_RECONCILED, LS_SUBMITTED, LS_EXECUTE_GRANTED)

    @staticmethod
    def _release_reconciled_in_tx(cur, batch_id, terminal_id, ticket, ticket_row,
                                   now_ms, expected_intent_state, *allowed_states) -> None:
        """在调用方事务内精确释放租约（R6 + PR-1B）。

        必要条件（缺一不释放）：
          - terminal_id + ticket + batch_id + lease_version + identifier 全匹配；
          - identifier > 0（=0 表示身份不明，隔离不释放）；
          - owner_state 属于 allowed_states（仅 GRANTED/SUBMITTED）；
          - 该 ticket 的 submit intent 精确存在且 intent_state == expected_intent_state
            （刚由本事务前置 UPDATE 写成 RECONCILED；防止不同 intent/批次误核销）；
          - intent_state != CONFLICT（冲突证据隔离，绝不自动释放）。
        rowcount==0 不抛异常——核销已成功，租约可能已被其它路径释放；绝不放宽条件。
        """
        lv = int(ticket_row["lease_version"] or 0)
        ident = int(ticket_row["position_identifier"] or 0)
        if ident <= 0:
            return  # 身份不明 → 隔离，不释放
        marks = ",".join("?" for _ in allowed_states)
        cur.execute(
            "UPDATE position_close_leases SET owner_state=?, released_at_ms=? "
            "WHERE terminal_id=? AND position_ticket=? AND batch_id=? "
            "AND lease_version=? AND position_identifier=? AND owner_state IN (" + marks + ") "
            "AND EXISTS (SELECT 1 FROM batch_close_submit_intents si "
            "  WHERE si.terminal_id=? AND si.batch_id=? AND si.position_ticket=? "
            "  AND si.intent_state=? AND si.intent_state<>?)",
            (LS_RELEASED, now_ms, terminal_id, ticket,
             batch_id, lv, ident, *allowed_states,
             terminal_id, batch_id, ticket, expected_intent_state, IS_CONFLICT))

    # ------------------------------------------------------------------ 批次收口
    def reconcile_batch(self, batch_id, terminal_id,
                        snapshots: dict[int, PositionSnapshot]) -> list[ReconcileVerdict]:
        """逐 ticket 对账，批次只在全部 child RECONCILED 时才 CLOSED；部分不报完成。"""
        tickets = self.db.query(
            "SELECT position_ticket FROM batch_close_tickets WHERE batch_id=? AND terminal_id=?",
            (batch_id, terminal_id))
        verdicts = []
        for row in tickets:
            tk = int(row["position_ticket"])
            verdicts.append(self.reconcile_ticket(batch_id, terminal_id, tk, snapshots.get(tk)))
        all_done = bool(verdicts) and all(v.action == "RECONCILED" for v in verdicts)
        if all_done:
            with self.db.tx() as cur:
                cur.execute(
                    "UPDATE batch_close_orders SET batch_state=?, closed_at_ms=? WHERE batch_id=?",
                    (BATCH_RECONCILED, self.repo.clock(), batch_id))
        return verdicts

    # ------------------------------------------------------------------ 崩溃恢复编排
    def recover_intent(self, batch_id, terminal_id, ticket) -> dict:
        """崩溃恢复（§7.1）：只返回判定与证据，绝不重发。

        verdict:
          HAS_TERMINAL_RESULT — 有映射，恢复对账，不再调用交易接口
          IN_FLIGHT_RECONCILING — 授权已消耗但无结果，禁止重发
          NO_CALL_AUTHORIZATION — 未获授权，不得调用
          NO_INTENT — 无意图，无可恢复
        """
        intent = self._intent_for(batch_id, terminal_id, ticket)
        if intent is None:
            return {"verdict": "NO_INTENT", "action": "NONE"}
        cid = intent["client_intent_id"]
        mapping = self._mapping(terminal_id, cid)
        as_dict = lambda r: {k: r[k] for k in r.keys()} if r is not None else None
        if mapping is not None:
            return {"verdict": "HAS_TERMINAL_RESULT", "action": "RECONCILE_ONLY",
                    "client_intent_id": cid, "terminal_result": as_dict(mapping),
                    "intent": as_dict(intent)}
        if int(intent["call_attempted"]) == 1:
            return {"verdict": "IN_FLIGHT_RECONCILING", "action": "QUERY_ONLY_NO_RESUBMIT",
                    "client_intent_id": cid, "intent": as_dict(intent)}
        return {"verdict": "NO_CALL_AUTHORIZATION", "action": "MUST_NOT_CALL",
                "client_intent_id": cid, "intent": as_dict(intent)}

    def list_inflight(self, terminal_id) -> list[dict]:
        """管理员解除急停前列出在途请求（F0 §4.3 R13 步骤①）。"""
        rows = self.db.query(
            "SELECT * FROM batch_close_submit_intents WHERE terminal_id=? AND "
            "intent_state IN (?,?)", (terminal_id, IS_IN_FLIGHT, "SUBMITTED"))
        return [{k: r[k] for k in r.keys()} for r in rows]

    def assert_no_resubmit(self, terminal_id, client_intent_id) -> bool:
        """防重复铁律：同一 client_intent_id 只能有一条 result 映射；调用次数 ≤1。"""
        rows = self.db.query(
            "SELECT terminal_request_id FROM intent_terminal_result_map "
            "WHERE terminal_id=? AND client_intent_id=?", (terminal_id, client_intent_id))
        return len(rows) <= 1
