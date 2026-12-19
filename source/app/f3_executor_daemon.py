"""F3 常驻执行器（生产接入闭环的最后一环）.

职责：轮询 copier.db 找 execution_owner=CLAIMED_BY_F3 的全平批次，
取该批次 tickets，复用 F3 三阶段握手（BatchLinkController）让从端 EA
OrderSendAsync 并发平仓，核验 deal 后把批次推进到 COMPLETED。

安全边界（GPT 2026-12-14 裁决）：
- 只处理 CLAIMED_BY_F3 的批次；worker 已因单写入者仲裁跳过这些 ticket。
- UNKNOWN / FROZEN / WAL 损坏 → fail-closed，绝不回退 worker 逐笔补单。
- ACK_RESULT / OrderSendAsync 返回成功 != 成交完成：必须核验 deal + 持仓归零。
- 只在 Magic 47119999（测试）验证通过后才允许配生产 Magic。

本模块默认不被主程序启动；需显式运行 python -m app.f3_executor_daemon。
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import time

log = logging.getLogger("f3.executor")

# 执行权状态（F0 冻结语义）
OWNER_PENDING = "PENDING"
OWNER_CLAIMED = "CLAIMED_BY_F3"
OWNER_SUBMITTING = "SUBMITTING"
OWNER_RECONCILING = "RECONCILING"
OWNER_COMPLETED = "COMPLETED"
OWNER_UNKNOWN = "UNKNOWN"
OWNER_FROZEN = "FROZEN"


def collect_batch_tickets(db, batch_id: str) -> list:
    """从 copier.db 取批次内所有 ticket（F3 执行目标快照）。

    取全字段：daemon resume 用这些快照重建 BatchHandoff 内存态，
    不再依赖进程内 prepare（GPT P1-1/P1-2，避免重复建批 UNIQUE 冲突）。
    """
    rows = db.query(
        "SELECT terminal_id, position_ticket, position_identifier, mapping_id, "
        "symbol, side, target_volume, volume_step, target_volume_units, "
        "remaining_units, grant_state, submit_state, owner_state, final_state, "
        "lease_version, grant_seq "
        "FROM batch_close_tickets WHERE batch_id=? ORDER BY position_ticket",
        (batch_id,))
    return [dict(r) for r in rows]


def _claim_single_writer(db, batch_id: str) -> bool:
    """单写入者 CAS：CLAIMED_BY_F3 → SUBMITTING，仅一个执行者拿到。

    GPT 裁决：同一批次只有一个真实执行者。即使误起两个 daemon，
    条件 UPDATE 也保证只有一个能推进状态并继续握手。
    """
    with db.tx() as cur:
        cur.execute(
            "UPDATE batch_close_orders SET execution_owner=? "
            "WHERE batch_id=? AND execution_owner=?",
            (OWNER_SUBMITTING, batch_id, OWNER_CLAIMED))
        return cur.rowcount == 1


def _resume_handoff_tickets(controller, ticket_rows: list) -> None:
    """从 DB 快照重建 BatchHandoff._tickets 内存态（daemon resume 专用）。

    f1_handoff.py 的 ack_persisted/commit_all/issue_grant/submit_intent 都读
    self._tickets[ticket]['lease_version'|'identifier']，正常由 prepare() 填充；
    daemon 跳过 prepare，必须 aquí 用冻结快照恢复，否则 KeyError。
    纯注入内存态，不改 F0 冻结代码。
    """
    controller.handoff._tickets = {}
    for r in ticket_rows:
        tk = int(r["position_ticket"])
        controller.handoff._tickets[tk] = {
            "identifier": int(r["position_identifier"]),
            "mapping_id": int(r["mapping_id"] or 0),
            "symbol": r.get("symbol"),
            "side": r.get("side"),
            "lease_version": int(r["lease_version"] or 0),
        }


def _targets_from_tickets(ticket_rows: list) -> list:
    """把 batch_close_tickets 快照转成 BatchLinkController 需要的 targets。"""
    out = []
    for r in ticket_rows:
        out.append({
            "ticket": int(r["position_ticket"]),
            "identifier": int(r["position_identifier"]),
            "mapping_id": int(r["mapping_id"] or 0),
            "symbol": r.get("symbol") or "",
            "side": r.get("side") or "",
            "volume": float(r["target_volume"] or 0),
            "step": float(r["volume_step"] or 0.01),
            "units": int(r["target_volume_units"] or 1),
            "remaining_units": int(r["remaining_units"] or r["target_volume_units"] or 1),
            "snapshot_version": 1,
        })
    return out


# Only columns that actually exist in copier.db batch_close_orders may be
# written. An arbitrary `extra` key used to produce sqlite3.OperationalError
# on the F3 exception path, masking the original handshake failure and leaving
# the batch stuck in CLAIMED forever (2026-12-14 live failure).
OWNER_UPDATE_FIELDS = frozenset({
    "execution_owner", "batch_state", "closed_at_ms",
    "last_error", "last_deal_count", "last_submitted",
    "updated_at_ms", "attempt_count",
})
MAX_CLAIMED_ATTEMPTS = 3   # no infinite retry of a stuck CLAIMED batch

# 全平聚合静默窗口：controller 在 FULLCLOSE_MERGE_MS(400ms) 内把同一轮所有
# CLOSE_FULL 追加进同一个 batch。daemon 必须等这个窗口过去、票收齐后才执行，
# 否则第一个 CLAIM 到达就握手，会把只含 1 票的快照发出去（其余票留在 CLAIMED
# 永不执行）。取 500ms > 400ms，留 100ms 余量。
BATCH_SETTLE_MS = 500
# R1.2: 已提交批次的对账接管静默窗口。给共享内存/成交落地留时间，
# 也避免和本轮刚写入的 RECONCILING 状态竞争。
RECONCILE_SETTLE_MS = 800


def _now_ms() -> int:
    return int(time.time() * 1000)


def mark_owner(db, batch_id: str, state: str, **extra) -> None:
    """Write execution-owner state. Rejects unknown fields (fail loud, not SQL error)."""
    unknown = set(extra) - OWNER_UPDATE_FIELDS
    if unknown:
        raise ValueError(f"mark_owner: unsupported fields {sorted(unknown)}")
    fields = {"execution_owner": state, "updated_at_ms": _now_ms()}
    fields.update(extra)
    cols = ", ".join(f"{k}=?" for k in fields)
    db.execute(f"UPDATE batch_close_orders SET {cols} WHERE batch_id=?",
               (*fields.values(), batch_id))


def _frozen_fallback(batch_id: str, state: str, original: BaseException,
                     diag: BaseException) -> None:
    """Last-resort persistent record when copier.db itself is not writable.

    A diagnosis write failing must never silently leave a batch with no trace.
    Append-only JSON line; the recovery watchdog reads this alongside the DB.
    """
    try:
        path = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                            "f3_diagnosis_fallback.jsonl")
        import json
        with open(path, "a", encoding="utf-8") as fh:
            fh.write(json.dumps({
                "ts_ms": _now_ms(), "batch_id": batch_id, "state": state,
                "original": f"{type(original).__name__}: {original}"[:1000],
                "diagnosis_error": str(diag)[:500],
            }, ensure_ascii=False) + "\n")
            fh.flush()
            os.fsync(fh.fileno())
        log.error("F3 batch %s diagnosis persisted to fallback file", batch_id)
    except Exception:
        log.critical("F3 batch %s: diagnosis write AND fallback both failed", batch_id)


def safe_mark_owner(db, batch_id: str, state: str, original: BaseException,
                    **extra) -> bool:
    """Best-effort state write in an exception path.

    Never raises: a failed diagnosis write must not mask the original failure.
    """
    extra.setdefault("last_error", f"{type(original).__name__}: {original}"[:500])
    try:
        mark_owner(db, batch_id, state, **extra)
        return True
    except Exception as diag_exc:
        log.error("F3 batch %s diagnosis write failed: %s", batch_id, diag_exc)
        _frozen_fallback(batch_id, state, original, diag_exc)
        return False


def _writeback_mappings(db, ticket_rows: list, closed_tickets: set) -> int:
    """F4 真实核销后回写 copy_mappings（R1+R2）。

    只回写已被 F4 判定 RECONCILED 的票（closed_tickets）。不再用 ACK 的
    deal_count>0 作为依据——异步下单 ACK 的 deal_count 恒为 0，但成交随后发生。
    """
    now = int(time.time() * 1000)
    n = 0
    with db.tx() as cur:
        for r in ticket_rows:
            tk = int(r["position_ticket"])
            mid = int(r["mapping_id"] or 0)
            if mid <= 0 or tk not in closed_tickets:
                continue
            cur.execute(
                "UPDATE copy_mappings SET status='CLOSED', updated_at_ms=?, "
                "error_message=NULL WHERE id=?",
                (now, mid))
            n += cur.rowcount
    return n


# ---- R1: ACK_RESULT 只做「提交回执」校验，绝不读 deal_count 判成交 ----
# MT5 order_send / OrderSendAsync 的成功回执码。10008=PLACED, 10009=DONE。
SUBMIT_OK_RETCODES = frozenset({10008, 10009})


def validate_submission_ack(pending: list, ack: dict) -> dict:
    """把 ACK_RESULT 解释为提交证据（不是成交证据）。

    返回 {ticket: "SUBMITTED" | "SUBMIT_UNKNOWN_OR_REJECTED"}。
    - ticket 集合必须与 pending 完全一致（不缺不增），否则 fail-fast。
    - request_id>0 且 retcode 在成功集合才算 SUBMITTED。
    - deal_count 完全不参与判定——异步时它恒为 0，不代表未成交。
    """
    items = ack.get("items") or []
    expected = {int(t["position_ticket"]) for t in pending}
    by_ticket = {}
    for it in items:
        tk = int(it.get("position_ticket", 0))
        if tk in by_ticket:
            raise ValueError(f"ACK duplicate ticket={tk}")
        by_ticket[tk] = it
    if set(by_ticket) != expected:
        raise ValueError(
            f"ACK_RESULT ticket set mismatch: got={sorted(by_ticket)} expected={sorted(expected)}")

    verdicts = {}
    for row in pending:
        tk = int(row["position_ticket"])
        it = by_ticket[tk]
        request_id = int(it.get("terminal_request_id", 0))
        retcode = int(it.get("submit_retcode", 0))
        verdicts[tk] = ("SUBMITTED" if request_id > 0 and retcode in SUBMIT_OK_RETCODES
                        else "SUBMIT_UNKNOWN_OR_REJECTED")
    return verdicts


def persist_submit_evidence(repo, batch_id: str, terminal_id: str, ack: dict) -> int:
    """把 ACK 里的 client_intent_id → terminal_request_id 映射事务化落库（幂等）。

    这是 F4 六维归因的锚点：没有它，后续成交 deal 无法回溯到本批 intent。
    """
    n = 0
    for it in (ack.get("items") or []):
        cid = str(it.get("client_intent_id", "") or "")
        tri = int(it.get("terminal_request_id", 0))
        if not cid or tri <= 0:
            continue
        repo.record_terminal_result(
            cid, tri, int(it.get("submit_result", 0)),
            int(it.get("submit_retcode", 0)),
            terminal_id=terminal_id, batch_id=batch_id)
        n += 1
    return n


def deal_units_from_volume(volume: float, step: float, provided=None) -> int:
    """把 MT5 成交量按 volume_step 换算为整数单位（R2 关键换算）。

    上下文未提供 deal_volume_units 时必须按 step 换算，否则 F4 filled 恒为 0，
    异步成交永远判 UNKNOWN。已提供且 >0 时以提供值为准（EA NDJSON 可能带单位）。
    """
    if provided is not None and int(provided) > 0:
        return int(provided)
    if step <= 0 or volume <= 0:
        return 0
    return max(1, int(round(volume / step)))


def persist_ndjson_rejections(evidence_path: str, batch_id: str, terminal_id: str,
                               rejected: list[dict]) -> tuple[bool, str]:
    """把 NDJSON 永久拒收/解析拒绝写入独立 append-only 审计，再允许推进消费游标。

    每条记录带稳定 event_id；重试时先扫描已有 ID，避免 offset 未提交导致审计重复。
    flush + fsync 成功才返回 True。任何 I/O 错误都返回 False，调用方必须保持旧 offset。
    """
    if not rejected:
        return True, ""
    if not evidence_path:
        return False, "NO_EVIDENCE_PATH_FOR_REJECTION_AUDIT"
    import hashlib
    audit_path = os.path.join(os.path.dirname(os.path.abspath(evidence_path)),
                              "xcat_f3_rejected_evidence.ndjson")
    rows = []
    for item in rejected:
        payload = {
            "schema": 1,
            "batch_id": str(batch_id),
            "terminal_id": str(terminal_id),
            "rejection": item,
        }
        canonical = json.dumps(payload, ensure_ascii=False, sort_keys=True,
                               separators=(",", ":"), default=str)
        payload["event_id"] = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
        rows.append((payload["event_id"], json.dumps(
            payload, ensure_ascii=False, sort_keys=True, default=str) + "\n"))
    try:
        os.makedirs(os.path.dirname(audit_path), exist_ok=True)
        existing = set()
        if os.path.exists(audit_path):
            with open(audit_path, "r", encoding="utf-8", errors="replace") as src:
                for line in src:
                    try:
                        audit_row = json.loads(line)
                        if not isinstance(audit_row, dict):
                            return False, "REJECTION_AUDIT_CONTAINS_CORRUPT_LINE"
                        event_id = audit_row.get("event_id")
                        if not isinstance(event_id, str) or len(event_id) != 64:
                            return False, "REJECTION_AUDIT_MISSING_EVENT_ID"
                        existing.add(event_id)
                    except (ValueError, TypeError, AttributeError):
                        # 已损坏的审计行不能被静默修复或覆盖；拒绝推进 offset。
                        return False, "REJECTION_AUDIT_CONTAINS_CORRUPT_LINE"
        with open(audit_path, "a", encoding="utf-8", newline="\n") as dst:
            for event_id, line in rows:
                if event_id not in existing:
                    dst.write(line)
                    existing.add(event_id)
            dst.flush()
            os.fsync(dst.fileno())
        return True, audit_path
    except OSError as exc:
        return False, f"REJECTION_AUDIT_WRITE_FAILED:{type(exc).__name__}:{exc}"


def load_inout_alerts(evidence_path: str, batch_id: str) -> list[dict]:
    """读取 EA 的 INOUT 反手审计。损坏/字段不完整/读取失败都触发 UNKNOWN。
    本批存在 INOUT 时必须人工核实，绝不把 ticket 消失当作原仓生命周期结束。
    """
    if not evidence_path:
        return []
    path = os.path.join(os.path.dirname(evidence_path), "xcat_f3_inout_audit.ndjson")
    if not os.path.exists(path):
        return []
    out = []
    try:
        with open(path, "r", encoding="utf-8", errors="strict") as f:
            for lineno, line in enumerate(f, start=1):
                line = line.strip()
                if not line:
                    continue
                try:
                    o = json.loads(line)
                except (ValueError, TypeError) as exc:
                    raise ValueError(f"INOUT audit JSON invalid at line {lineno}") from exc
                # 审计文件损坏/字段不完整时不能静默忽略，否则可能把反手误判成平仓完成。
                try:
                    schema = int(o["schema"])
                    kind = str(o["kind"])
                    row_batch = str(o["batch"])
                    deal = int(o["deal"])
                    identifier = int(o["identifier"])
                    entry = int(o["entry"])
                    volume = float(o["volume"])
                    intent = str(o["intent"])
                except (KeyError, TypeError, ValueError) as exc:
                    raise ValueError(f"INOUT audit fields invalid at line {lineno}") from exc
                if (schema != 1 or kind != "INOUT" or len(row_batch) < 8 or
                        len(intent) < 8 or deal <= 0 or identifier <= 0 or
                        entry != 2 or volume <= 0):
                    raise ValueError(f"INOUT audit values invalid at line {lineno}")
                if row_batch != batch_id:
                    continue
                out.append({"deal_ticket": deal,
                            "position_identifier": identifier,
                            "deal_volume": volume,
                            "entry": entry,
                            "intent": intent})
    except OSError as exc:
        raise RuntimeError(f"INOUT audit read failed: {type(exc).__name__}") from exc
    return out


# ---- R2: 接通现有 F4 对账器（不是新建） ----
# f4_reconcile.py 已实现六维归因/五态判定/崩溃恢复；daemon 之前从不调用它。
# 这里把「MT5 真实持仓 + 成交 deal」注入 Reconciler，做最终完成判定。

def reconcile_batch_with_mt5(db, repo, batch_id: str, terminal_id: str,
                             ticket_rows: list, mt5_ctx=None) -> dict:
    """用 F4 对账本批。只有全部票 RECONCILED（持仓归零+归因成交达标）才完成。

    mt5_ctx 是注入的查询上下文（真机为 Mt5ReconcileContext，测试为假对象）：
      - positions_get(ticket) -> list[dict] 每项含 volume / ticket
      - close_deals(identifier) -> list[dict] 成交历史（DEAL_ENTRY_OUT 等）
    未提供 mt5_ctx → fail-closed：保持 RECONCILING，绝不宣布完成。
    """
    if mt5_ctx is None:
        return {"ok": False, "reason": "NO_MT5_CONTEXT",
                "detail": "no MT5 position/deal evidence; stay RECONCILING (fail-closed)"}

    sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(
        os.path.abspath(__file__))), "f1_batch_close"))
    from f4_reconcile import (Reconciler, DealEvidence, PositionSnapshot,
                              load_deal_evidence, ReconcileError,
                              ATTR_EA_NDJSON, ATTR_HISTORY)

    rec = Reconciler(db, repo)
    now = int(time.time() * 1000)
    snapshots = {}
    attributed_any = False
    ndjson_rejected = []

    # ---- PR-1A 主证据：先读 EA NDJSON（带 client_intent_id，直归因）----
    # 断点续传：按 batch 保存 byte_offset，避免重复归因；文件轮换由 offset 越界
    # 自然截断（新文件更短则 seek 后读到空），DB UNIQUE(deal_ticket) 兜底去重。
    # PR-1E【原子消费】：游标推进必须在"证据成功入账"之后。这里先读 recs、不立即推进;
    # 待下方 2a 逐条入账全部成功后, 才 set_evidence_offset(new_off)。单条 record_deal
    # 抛异常 → 本轮游标停在 off 不动（下轮重读, 靠 UNIQUE(deal_ticket) 幂等去重）。
    # 这样彻底消除 GPT 指出的"先推游标后入账"导致证据永久丢失的窗口。
    ndjson_by_ticket: dict[int, list] = {}
    ndjson_off = 0
    ndjson_new_off = 0
    if mt5_ctx is not None and getattr(mt5_ctx, "evidence_path", None):
        # PR-1D：优先走 ctx 的 get/set（支持持久化）；旧 ctx 无这些方法时退化为直接 dict。
        if hasattr(mt5_ctx, "get_evidence_offset"):
            ndjson_off = mt5_ctx.get_evidence_offset(batch_id)
        else:
            ndjson_off = int(mt5_ctx.evidence_offsets.get(batch_id, 0))
        recs, ndjson_new_off, ndjson_rejected = load_deal_evidence(
            batch_id, mt5_ctx.evidence_path, ndjson_off, terminal_id)
        for er in recs:
            ndjson_by_ticket.setdefault(er.ticket, []).append(er)
        # 注意：此处【不】推进游标；见下方 2a 入账成功后的统一提交。

    # PR-1E：本轮 NDJSON 证据是否全部安全入账（含"明确拒收"）；有 DB 异常则 False → 游标不推进。
    ndjson_all_committed = True

    # PR-1E：INOUT 反手只读告警——按 identifier 关联本批, 记录证据但不并入平仓量。
    inout_alerts = []
    if getattr(mt5_ctx, "evidence_path", None):
        try:
            inout_alerts = load_inout_alerts(mt5_ctx.evidence_path, batch_id)
        except Exception as exc:
            detail = f"INOUT audit unreadable/invalid: {type(exc).__name__}: {exc}"[:1200]
            try:
                mark_owner(db, batch_id, OWNER_UNKNOWN, last_error=detail)
            except Exception as write_exc:
                log.exception("cannot persist INOUT audit failure fence batch=%s", batch_id)
                _frozen_fallback(batch_id, OWNER_UNKNOWN,
                                 RuntimeError(detail), write_exc)
            return {"ok": False, "reason": "INOUT_AUDIT_UNREADABLE_FAIL_CLOSED",
                    "error": detail, "offset_held": True}
        for _a in inout_alerts:
            log.error("F3 INOUT reversal requires manual reconciliation: batch=%s deal=%s "
                      "identifier=%s volume=%s entry=%s",
                      batch_id, _a["deal_ticket"], _a["position_identifier"],
                      _a["deal_volume"], _a["entry"])

    # INOUT 同时包含旧仓退出与反向仓建立，不能当作纯 OUT 平仓量。
    # 即使旧 position_ticket 已消失，也不能据此推断该仓位生命周期已结束。
    # 出现任何本批 INOUT，直接隔离为 UNKNOWN；不推进 NDJSON offset、不释放租约、
    # 不调用 EA COMPLETE。待人工核实反向仓/position_identifier 后再走受控恢复。
    if inout_alerts:
        detail = "INOUT reversal evidence requires manual review: " + json.dumps(
            inout_alerts, ensure_ascii=False, sort_keys=True, default=str)[:1200]
        try:
            mark_owner(db, batch_id, OWNER_UNKNOWN, last_error=detail)
        except Exception as exc:
            log.exception("cannot persist INOUT UNKNOWN fence batch=%s: %s", batch_id, exc)
            _frozen_fallback(batch_id, OWNER_UNKNOWN, RuntimeError(detail), exc)
        return {"ok": False, "reason": "INOUT_REVERSAL_REQUIRES_MANUAL_RECONCILIATION",
                "inout_alerts": inout_alerts, "offset_held": True}

    for r in ticket_rows:
        tk = int(r["position_ticket"])
        ident = int(r["position_identifier"])
        step = float(r.get("volume_step") or 0.01)
        target_units = int(r["target_volume_units"]) or 1

        # 1) 真实持仓快照（DB 无法直读 MT5，由注入上下文提供）
        pos = mt5_ctx.positions_get(tk)
        if pos is None:
            # 查询失败 → 不注入 snapshot → F4 判 UNKNOWN（fail-closed）
            snapshots[tk] = None
            continue
        remain_units = 0
        for p in pos:
            vol = float(p.get("volume", 0.0))
            remain_units += max(0, int(round(vol / step))) if step > 0 else int(vol)
        snapshots[tk] = PositionSnapshot(
            observed_at_ms=now, position_ticket=tk, remaining_units=remain_units,
            max_age_ms=10_000, now_ms=now)

        # 2a) PR-1A 主通道：EA NDJSON 直归因（intent + identifier，不依赖 request_id）。
        #     NDJSON 的 entry 已是 DEAL_ENTRY_OUT；单位按本票 volume_step 换算。
        for er in ndjson_by_ticket.get(tk, []):
            try:
                units = deal_units_from_volume(er.volume, step, None)
                ev = DealEvidence(
                    deal_ticket=er.deal, deal_time_msc=er.time_msc,
                    deal_entry=er.entry, deal_type=er.type,
                    deal_volume=er.volume, deal_volume_units=units,
                    deal_position_id=er.identifier,
                    terminal_request_id=0,  # NDJSON 主归因不靠 request_id
                    order_ticket=er.order or None,
                    attribution_source=ATTR_EA_NDJSON)
                rec.record_deal(batch_id, terminal_id, tk, ev,
                                client_intent_id=er.intent,
                                attribution_source=ATTR_EA_NDJSON)
                attributed_any = True
            except ReconcileError as exc:
                # 明确的字段冲突/身份不符/历史 deal → 永久拒收（重读也不会变合法）。
                # 记入本轮拒绝审计；这类证据可安全消费（游标可越过），不连累整批。
                ndjson_rejected.append({"reason": f"ndjson reject: {exc}",
                                        "deal": er.deal, "offset": er.end_offset})
                continue
            except Exception as exc:
                # PR-1E：DB 异常/未知错误 → 证据未落库, 本轮游标必须停住, 下轮重读重试。
                # 绝不能让这条 deal 因游标前进而永久丢失（UNIQUE 保证已入账的不重复）。
                ndjson_all_committed = False
                log.warning("NDJSON evidence record_deal failed (offset held): deal=%s err=%s",
                            er.deal, exc)

        # 2b) 备用通道：MT5 历史 deal（DEAL_ORDER+position_id），供 NDJSON 缺失时补归因。
        for d in (mt5_ctx.close_deals(ident) or []):
            try:
                vol = float(d.get("deal_volume", 0.0))
                # 按本票 volume_step 换算整数单位，避免 filled 恒为 0 → F4 永远 UNKNOWN
                units = deal_units_from_volume(vol, step, d.get("deal_volume_units"))
                ev = DealEvidence(
                    deal_ticket=int(d["deal_ticket"]),
                    deal_time_msc=int(d.get("deal_time_msc", 0)),
                    deal_entry=int(d.get("deal_entry", 1)),
                    deal_type=int(d.get("deal_type", 1)),
                    deal_volume=vol,
                    deal_volume_units=int(units),
                    deal_position_id=int(d.get("deal_position_id", ident)),
                    terminal_request_id=int(d.get("terminal_request_id", 0)),
                    order_ticket=d.get("order_ticket"),
                    attribution_source=ATTR_HISTORY)
                rec.record_deal(batch_id, terminal_id, tk, ev,
                                attribution_source=ATTR_HISTORY)
                attributed_any = True
            except Exception:
                # 无法归因到本批的成交（其他 EA/手动/历史）→ 不记入本批
                continue

    # PR-1F：拒绝证据必须先持久化审计，再允许提交消费游标。
    # ReconcileError 属永久拒收，但不能只留在内存；解析拒绝与语义拒绝统一 fsync。
    # 若审计文件不可写/含损坏行，保持旧 offset，下轮重读，不丢失拒绝证据。
    rejection_audit_ok = True
    rejection_audit_path = ""
    if mt5_ctx is not None and getattr(mt5_ctx, "evidence_path", None) and ndjson_rejected:
        rejection_audit_ok, rejection_audit_path = persist_ndjson_rejections(
            mt5_ctx.evidence_path, batch_id, terminal_id, ndjson_rejected)
        if not rejection_audit_ok:
            ndjson_all_committed = False
            log.error("NDJSON rejection audit failed; holding offset batch=%s reason=%s",
                      batch_id, rejection_audit_path)

    # 只有成交入账成功 + 永久拒绝审计已 fsync，才能推进游标。
    if mt5_ctx is not None and getattr(mt5_ctx, "evidence_path", None) and ndjson_all_committed:
        if hasattr(mt5_ctx, "set_evidence_offset"):
            mt5_ctx.set_evidence_offset(batch_id, ndjson_new_off)
        else:
            mt5_ctx.evidence_offsets[batch_id] = ndjson_new_off

    verdicts = rec.reconcile_batch(batch_id, terminal_id, snapshots)
    all_done = bool(verdicts) and all(v.action == "RECONCILED" for v in verdicts)
    if not all_done:
        states = {v.ticket: v.final_state for v in verdicts}
        return {"ok": False, "reason": "NOT_ALL_RECONCILED", "states": states,
                "ndjson_rejected": len(ndjson_rejected),
                "ndjson_rejection_audit_persisted": rejection_audit_ok,
                "ndjson_rejection_audit_path": rejection_audit_path}

    closed_tickets = {int(v.ticket) for v in verdicts}
    wb = _writeback_mappings(db, ticket_rows, closed_tickets)
    # 1.8A：F4 已证明全平 → 让 EA 受控收口旧 WAL（解除历史 SUBMITTED 冻结）。
    # 回调失败不改变 DB 核销结果（DB 是成交权威），只记录供告警/人工核实。
    wal_complete = None
    if mt5_ctx is not None:
        cb = getattr(mt5_ctx, "wal_complete_cb", None)
        if callable(cb):
            try:
                wal_complete = cb(batch_id)
            except Exception as exc:
                wal_complete = {"ok": False, "error": f"{type(exc).__name__}: {exc}"}
                log.error("WAL complete callback failed for %s: %s", batch_id, exc)
    mark_owner(db, batch_id, OWNER_COMPLETED, closed_at_ms=now)
    return {"ok": True, "reason": "reconciled_and_completed",
            "closed": len(closed_tickets), "mappings_closed": wb,
            "attributed_any": attributed_any,
            "ndjson_rejected": len(ndjson_rejected),
            "ndjson_rejection_audit_persisted": rejection_audit_ok,
            "ndjson_rejection_audit_path": rejection_audit_path,
            "wal_complete": wal_complete}


def _submit_ever_authorized(db, batch_id: str, terminal_id: str, tickets: list) -> tuple[bool, str]:
    """判断 SUBMITTING 批次是否可能已消费调用权 / 已下发终端命令（PR-1B）。

    返回 (可能已发出, 阶段说明)。安全边界取"OR"：任一票有授权/结果证据即视为
    可能已发出，只能对账，绝不重发——宁可保留 UNKNOWN 也不重复平仓。
    证据优先级：
      - f3_execute_prepared 哨兵存在 → 发 CMD 前已持久化"执行意图已准备"（PR-1D），
        命令可能已发出 → 一律只读对账，绝不回退重发（消除 GPT 指出的崩溃窗口）；
      - intent_terminal_result_map 有记录 → 已拿到 request_id → 已下单；
      - call_attempted=1 → 调用权已消耗（CMD7 已裁决）；
      - intent_state IN (CALL_AUTHORIZED, SUBMITTED, CONFLICT) → 已进入/越过授权。
    都没有 → 处于 HANDED_OFF/PREPARED/COMMITTED，尚未授权，可安全回退重走握手。
    """
    ever = False
    stages = []
    # PR-1D：先查发 CMD 前哨兵——只要有记录, 就证明进程越过"决定发送"点,
    # 无法排除命令已到 EA, 必须按"可能已发出"处理。
    try:
        sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(
            os.path.abspath(__file__))), "f1_batch_close"))
        from f1_db import Repo as F1Repo
        if F1Repo(db).has_execute_prepared(batch_id, terminal_id):
            return True, "EXECUTE_PREPARED_SENTINEL_PRESENT"
    except Exception as exc:
        # 查询失败一律按"可能已发出"fail-closed, 绝不因此回退重发
        return True, f"PREPARED_CHECK_ERROR_{type(exc).__name__}"
    for r in tickets:
        tk = int(r["position_ticket"])
        intent = db.query_one(
            "SELECT intent_state, call_attempted, call_authorized_at_ms "
            "FROM batch_close_submit_intents "
            "WHERE batch_id=? AND terminal_id=? AND position_ticket=?",
            (batch_id, terminal_id, tk))
        # 用 ticket 精确查 intent → cid → result map
        # PR-1D bugfix：mapping 必须在每轮开头初始化, 否则 cid_row 为空时
        # 下方 `if mapping is not None` 触发 UnboundLocalError（原隐藏缺陷）。
        mapping = None
        cid_row = db.query_one(
            "SELECT client_intent_id FROM batch_close_submit_intents "
            "WHERE batch_id=? AND terminal_id=? AND position_ticket=?",
            (batch_id, terminal_id, tk))
        if cid_row:
            mapping = db.query_one(
                "SELECT terminal_request_id FROM intent_terminal_result_map "
                "WHERE terminal_id=? AND client_intent_id=?",
                (terminal_id, str(cid_row["client_intent_id"])))
        if mapping is not None:
            ever = True
            stages.append(f"{tk}:HAS_RESULT")
        elif intent is not None:
            st = str(intent["intent_state"] or "")
            if int(intent["call_attempted"] or 0) == 1 or st in (
                    "CALL_AUTHORIZED", "SUBMITTED", "CONFLICT", "IN_FLIGHT_RECONCILING"):
                ever = True
                stages.append(f"{tk}:{st or 'CALL_ATTEMPTED'}")
            else:
                stages.append(f"{tk}:{st or 'COMMITTED'}")
        else:
            stages.append(f"{tk}:NO_INTENT")
    return ever, ",".join(stages)


def recover_submitting_batch(db, f3_ctl_factory, batch_id: str) -> dict:
    """SUBMITTING 批次分阶段恢复（PR-1B，KIMI P0）。

    - 可能已消费调用权/已下发 CMD7 → 只做 F4 对账，绝不重发（防重复平仓）。
    - 确认从未授权（无 result map、call_attempted=0、intent 仅 COMMITTED）→
      把批次回退 CLAIMED 并清 attempt_count，让执行器重走完整握手（补上
      "CAS 成 SUBMITTING 后、send_execute 前崩溃"这个永久悬置的洞）。
    - 批次无票/无 terminal_id → fail-closed 保持 UNKNOWN。
    """
    tickets = collect_batch_tickets(db, batch_id)
    if not tickets:
        return {"ok": False, "reason": "no tickets"}
    tid_row = db.query_one(
        "SELECT terminal_id FROM batch_close_tickets WHERE batch_id=? LIMIT 1",
        (batch_id,))
    terminal_id = tid_row["terminal_id"] if tid_row else ""
    if not terminal_id:
        return {"ok": False, "reason": "no terminal_id"}

    ever, stages = _submit_ever_authorized(db, batch_id, terminal_id, tickets)
    if ever:
        # 已授权/已下单 → 只读对账
        log.info("SUBMITTING batch %s stages=%s → reconcile_only (already authorized)",
                 batch_id, stages)
        return reconcile_existing_batch(db, f3_ctl_factory, batch_id)

    # 从未授权：安全回退到 CLAIMED 重走握手。CAS 保护：仅 SUBMITTING → CLAIMED。
    with db.tx() as cur:
        cur.execute(
            "UPDATE batch_close_orders SET execution_owner=?, attempt_count=0, "
            "updated_at_ms=? WHERE batch_id=? AND execution_owner=?",
            (OWNER_CLAIMED, _now_ms(), batch_id, OWNER_SUBMITTING))
        reclaimed = cur.rowcount == 1
    if reclaimed:
        log.info("SUBMITTING batch %s stages=%s → reclaimed to CLAIMED (never authorized)",
                 batch_id, stages)
        return {"ok": True, "reason": "reclaimed_never_authorized", "stages": stages}
    return {"ok": False, "reason": "reclaim CAS lost (another writer)", "stages": stages}


def reconcile_existing_batch(db, f3_ctl_factory, batch_id: str) -> dict:
    """接管一个已提交但未收口的批次（RECONCILING/UNKNOWN）。

    只做「查询 + F4 对账」，绝不重新握手/重新授权/重新下单——旧命令可能已
    写入共享内存，重放会导致重复平仓。这解决 CAS 成 SUBMITTING 后 daemon
    崩溃、worker 又因租约 SKIP 导致批次永久悬置的问题（R1.2）。
    """
    tickets = collect_batch_tickets(db, batch_id)
    if not tickets:
        return {"ok": False, "reason": "no tickets"}
    tid_row = db.query_one(
        "SELECT terminal_id FROM batch_close_tickets WHERE batch_id=? LIMIT 1",
        (batch_id,))
    terminal_id = tid_row["terminal_id"] if tid_row else ""
    if not terminal_id:
        return {"ok": False, "reason": "no terminal_id"}

    sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(
        os.path.abspath(__file__))), "f1_batch_close"))
    from f1_db import Repo as F1Repo
    repo = F1Repo(db)
    mt5_ctx = getattr(f3_ctl_factory, "mt5_ctx", None)
    return reconcile_batch_with_mt5(
        db, repo, batch_id, terminal_id, tickets, mt5_ctx)


def run_once(db, f3_ctl_factory, batch_id: str) -> dict:
    """处理单个批次：fail-closed 门禁 → 单写入者 CAS → resume 握手 → 核验 → 回写。"""
    # fail-closed 必须最优先：批次不得处于冻结/未知/非CLAIMED。
    # 顺序错误（先查ticket后查owner）会让 UNKNOWN 批次绕过门禁——GPT 裁决。
    row = db.query_one(
        "SELECT execution_owner, attempt_count FROM batch_close_orders WHERE batch_id=?",
        (batch_id,))
    if not row:
        return {"ok": False, "reason": "batch not found"}
    owner = row["execution_owner"]
    if owner in (OWNER_UNKNOWN, OWNER_FROZEN):
        return {"ok": False, "reason": f"FAIL_CLOSED owner={owner}"}
    if owner != OWNER_CLAIMED:
        return {"ok": False, "reason": f"owner not CLAIMED: {owner}"}

    # No infinite retry of a CLAIMED batch. Each dispatch attempt is counted;
    # after MAX_CLAIMED_ATTEMPTS it is frozen to UNKNOWN and leaves the normal
    # queue (main() only selects CLAIMED). A watchdog must reconcile it.
    attempts = int(row["attempt_count"] or 0) + 1
    try:
        mark_owner(db, batch_id, owner, attempt_count=attempts)
    except Exception as exc:
        # Cannot even count the attempt -> fail closed, do not execute.
        _frozen_fallback(batch_id, OWNER_UNKNOWN, exc, exc)
        return {"ok": False, "reason": "attempt counter write failed (FAIL_CLOSED)"}
    if attempts > MAX_CLAIMED_ATTEMPTS:
        safe_mark_owner(
            db, batch_id, OWNER_UNKNOWN,
            RuntimeError(f"CLAIMED retried {attempts - 1}x > {MAX_CLAIMED_ATTEMPTS}"))
        return {"ok": False, "reason": "CLAIMED retry limit exceeded -> UNKNOWN"}

    tickets = collect_batch_tickets(db, batch_id)
    if not tickets:
        # GPT P1-1：取票为空说明 CLAIM 没写快照。fail-closed 冻结，绝不回退逐笔。
        safe_mark_owner(db, batch_id, OWNER_UNKNOWN,
                        RuntimeError("no tickets in CLAIMED batch (P1-1断链)"))
        return {"ok": False, "reason": "no tickets in batch (FAIL_CLOSED)"}

    # 已有 final_state 的票跳过，避免重复执行
    pending = [t for t in tickets if t.get("final_state") not in ("RECONCILED", "CLOSED")]
    if not pending:
        mark_owner(db, batch_id, OWNER_COMPLETED)
        return {"ok": True, "reason": "already completed"}

    # 单写入者 CAS：CLAIMED→SUBMITTING，多 daemon 时只有一个拿到
    if not _claim_single_writer(db, batch_id):
        return {"ok": False, "reason": "another writer holds batch"}

    # PR-1D【消除 SUBMITTING 误回退窗口】：拿到写入权后、发任何 CMD 前,
    # 先持久化 EXECUTE_INTENT_PREPARED 哨兵并独立提交。此后无论崩在哪一步,
    # 恢复时 _submit_ever_authorized 看到哨兵即判"可能已发出", 只读对账, 绝不重发。
    try:
        sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(
            os.path.abspath(__file__))), "f1_batch_close"))
        from f1_db import Repo as F1Repo
        _repo_prepared = F1Repo(db)
        _tid_row = db.query_one(
            "SELECT terminal_id FROM batch_close_tickets WHERE batch_id=? LIMIT 1", (batch_id,))
        _prep_tid = _tid_row["terminal_id"] if _tid_row else ""
        _repo_prepared.mark_execute_prepared(
            batch_id, _prep_tid,
            [{"position_ticket": int(t["position_ticket"]),
              "client_intent_id": str(t.get("client_intent_id", "") or "")} for t in pending])
    except Exception as exc:
        # 哨兵写失败 = 无法证明"命令未发出" → fail-closed 标 UNKNOWN, 绝不发 CMD
        safe_mark_owner(db, batch_id, OWNER_UNKNOWN, exc)
        log.exception("F3 batch %s prepare sentinel failed (fail-closed)", batch_id)
        return {"ok": False, "reason": f"prepare_sentinel_failed: {type(exc).__name__}: {exc}"}

    try:
        targets = _targets_from_tickets(pending)
        # 工厂按真实 terminal_id + F3_ACTOR_ID 构造 controller（身份统一 P1-2）。
        # 关键：resume 模式——跳过 ctl.prepare()，从 DB 快照恢复 handoff 内存态，
        # 避免重复建批 UNIQUE 冲突（第3处断链）。
        ctl = f3_ctl_factory(batch_id, targets)
        _resume_handoff_tickets(ctl, pending)
        ctl.send_execute_and_collect_intents()
        ctl.commit_and_grant()
        ctl.two_step_authorize()
        ack = ctl.authorize_and_get_result()

        # ---- R1: ACK 只做提交回执校验，deal_count 一概不看 ----
        verdicts = validate_submission_ack(pending, ack)
        submitted = sum(1 for v in verdicts.values() if v == "SUBMITTED")

        # 落提交证据锚点（client_intent_id → terminal_request_id），供 F4 归因
        sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(
            os.path.abspath(__file__))), "f1_batch_close"))
        from f1_db import Repo as F1Repo
        repo = F1Repo(db)
        evidence_n = persist_submit_evidence(repo, batch_id, ctl.tid, ack)

        # 提交后一律进 RECONCILING；绝不因 deal_count=0 判失败，也绝不直接 COMPLETED
        mark_owner(db, batch_id, OWNER_RECONCILING,
                   last_deal_count=0, last_submitted=submitted)

        # ---- R2: 立即用 F4 对账（同步真机上下文可用时）----
        mt5_ctx = getattr(f3_ctl_factory, "mt5_ctx", None)
        result = reconcile_batch_with_mt5(
            db, repo, batch_id, ctl.tid, pending, mt5_ctx)
        result["submitted"] = submitted
        result["evidence_saved"] = evidence_n
        return result
    except Exception as exc:
        # Any handshake exception -> UNKNOWN (never auto-fall-back to worker).
        # safe_mark_owner NEVER raises: a failed diagnosis write must not
        # replace the original exception with sqlite3.OperationalError and
        # leave the batch stuck in CLAIMED (2026-12-14 live failure).
        safe_mark_owner(db, batch_id, OWNER_UNKNOWN, exc)
        log.exception("F3 batch %s failed", batch_id)
        return {"ok": False, "reason": f"{type(exc).__name__}: {exc}"}


def heartbeat_path_for(db_path: str, terminal_id: str) -> str:
    """PR-1E：心跳文件路径唯一推导规则——worker 写、controller 读必须用同一函数,
    否则 CLAIM 前门禁读不到心跳。按 db 目录 + 终端隔离。db_path 为空 → 返回 ""。"""
    if not db_path or not terminal_id:
        return ""
    hb_dir = os.path.dirname(db_path)
    safe_tid = "".join(c if (c.isalnum() or c in "-_") else "_" for c in str(terminal_id))
    return os.path.join(hb_dir, f"xc_f3_heartbeat_{safe_tid}.json")


def executor_healthy(heartbeat_path: str, terminal_id: str = "", db_path: str = "",
                     max_age_s: float = 5.0, strict: bool = False,
                     expected_terminal_id: str = "") -> tuple[bool, str]:
    """PR-1D/PR-1E 健康门禁：判断 executor 是否在线且身份匹配。

    返回 (healthy, reason)。校验：心跳文件存在、未过期(ts 在 max_age_s 内)、
    alive=True、last_error 为空、terminal_id 匹配、db_path 匹配。任一不满足 → 不健康。
    注意：本函数只用于"阻止新 CLAIM"，绝不释放历史租约、不改 UNKNOWN/CLAIMED 状态。

    PR-1E 修复（GPT 二轮 P0）：
      - strict=True（生产默认, 由 controller CLAIM / daemon poll 显式传入）：
        心跳路径为空 / 心跳缺 terminal_id / 心跳带 last_error → 一律不健康(fail-closed)。
      - strict=False（仅测试/独立开发显式选择）：空路径退化为"门禁未启用"→ 健康。
      - expected_terminal_id 非空时强制校验心跳 terminal_id 与之相等；缺失即不健康。
    """
    if not heartbeat_path:
        return (False, "NO_HEARTBEAT_PATH") if strict else (True, "heartbeat_disabled")
    if not os.path.exists(heartbeat_path):
        return False, "NO_HEARTBEAT_FILE"
    try:
        with open(heartbeat_path, "r", encoding="utf-8") as f:
            hb = json.load(f)
        age = time.time() - float(hb.get("ts", 0))
        if age > max_age_s:
            return False, f"HEARTBEAT_STALE_{age:.1f}s"
        if not hb.get("alive"):
            return False, "HEARTBEAT_NOT_ALIVE"
        # PR-1E：执行健康 ≠ 线程存活。poll 连续异常会写 last_error, 必须据此判不健康。
        if hb.get("last_error"):
            return False, f"HEARTBEAT_LAST_ERROR: {str(hb['last_error'])[:120]}"
        # PR-1E：严格模式下心跳缺 terminal_id 身份字段 = 不健康（防止空身份绕过门禁）。
        hb_tid = str(hb.get("terminal_id", "") or "")
        if strict and not hb_tid:
            return False, "HEARTBEAT_NO_TERMINAL_ID"
        want_tid = str(expected_terminal_id or terminal_id or "")
        if want_tid and hb_tid != want_tid:
            return False, "HEARTBEAT_TERMINAL_MISMATCH"
        if db_path and os.path.abspath(str(hb.get("db_path", ""))) != os.path.abspath(db_path):
            return False, "HEARTBEAT_DB_PATH_MISMATCH"
        return True, "OK"
    except Exception as exc:
        return False, f"HEARTBEAT_READ_ERROR_{type(exc).__name__}"


def poll_batch(db, ctl_factory, heartbeat_path: str = "", strict: bool = False,
               expected_terminal_id: str = "") -> int:
    """跑一轮批次扫描（CLAIMED 执行 + 已提交批次的 F4 对账接管）。返回处理数。

    PR-1D/PR-1E：CLAIMED 新执行前先过健康门禁——executor 心跳过期/身份不符/不健康
    → 本轮跳过新 CLAIM（不释放、不改状态）；已提交批次的只读 F4 对账不受影响。
    """
    handled = 0
    settle_before = _now_ms() - BATCH_SETTLE_MS

    # 健康门禁（只挡新 CLAIM）。terminal_id/db_path 从 ctl_factory 注入的心跳元数据读取。
    hb_tid = str(getattr(ctl_factory, "heartbeat_terminal_id", "") or "")
    hb_db = str(getattr(ctl_factory, "heartbeat_db_path", "") or "")
    hb_ok, hb_reason = executor_healthy(heartbeat_path, hb_tid, hb_db,
                                        strict=strict,
                                        expected_terminal_id=expected_terminal_id or hb_tid)
    if not hb_ok:
        log.warning("F3 health gate BLOCK new CLAIM: %s (heartbeat=%s)", hb_reason, heartbeat_path)

    # CLAIMED：正常执行握手（静默窗口 / MASTER_FLAT 屏障）
    # 不健康 → rows 置空, 本轮不领取新批次；下面"已提交批次只读对账"仍照常执行。
    rows = [] if not hb_ok else db.query(
        "SELECT batch_id, barrier_ready FROM batch_close_orders "
        "WHERE execution_owner=? AND "
        "(barrier_ready=1 OR COALESCE(updated_at_ms, created_at_ms)<=?) "
        "ORDER BY COALESCE(updated_at_ms, created_at_ms)",
        (OWNER_CLAIMED, settle_before))
    for r in rows:
        bid = r["batch_id"]
        via = "MASTER_FLAT屏障" if r["barrier_ready"] == 1 else "静默窗口"
        log.info("processing batch %s (via %s)", bid, via)
        result = run_once(db, ctl_factory, bid)
        log.info("batch %s result: %s", bid, result)
        handled += 1

    # R1.2 + PR-1B: SUBMITTING 走分阶段恢复（未授权可安全回退重走握手，
    # 已授权/已下单只读对账）；RECONCILING/UNKNOWN 一律只读 F4 对账。
    # 底线：非 CLAIMED 批次绝不重新授权/下单（旧命令可能已在途，重放=重复平仓）。
    reconcile_before = _now_ms() - RECONCILE_SETTLE_MS
    rrows = db.query(
        "SELECT batch_id, execution_owner FROM batch_close_orders "
        "WHERE execution_owner IN (?,?,?) AND "
        "COALESCE(updated_at_ms, created_at_ms)<=? "
        "ORDER BY COALESCE(updated_at_ms, created_at_ms)",
        (OWNER_SUBMITTING, OWNER_RECONCILING, OWNER_UNKNOWN, reconcile_before))
    for r in rrows:
        bid = r["batch_id"]
        owner = r["execution_owner"]
        log.info("recovering batch %s (owner=%s)", bid, owner)
        if owner == OWNER_SUBMITTING:
            result = recover_submitting_batch(db, ctl_factory, bid)
        else:
            # 硬门禁：RECONCILING/UNKNOWN/FROZEN 只读对账，不重发（代码级，不只注释）。
            result = reconcile_existing_batch(db, ctl_factory, bid)
        log.info("batch %s recover result: %s", bid, result)
        handled += 1
    return handled


class Mt5ReconcileContext:
    """注入给 F4 的 MT5 查询适配器，复用 worker 的 mt5 连接 + mt5_lock。

    绝不另开 MT5 连接（避免跨进程/跨线程连接竞争）。worker 构造时传入
    其 self.mt5 与 self.mt5_lock。
    """

    def __init__(self, mt5, mt5_lock, symbol_by_ticket=None,
                 evidence_path=None, evidence_offsets=None, wal_complete_cb=None,
                 evidence_offsets_path=None, terminal_id=""):
        self.mt5 = mt5
        self.lock = mt5_lock
        # PR-1E：真实 terminal_id 由 worker 显式注入, 供心跳门禁身份绑定使用。
        self.terminal_id = str(terminal_id or "")
        self._symbol_by_ticket = dict(symbol_by_ticket or {})
        # PR-1A：EA NDJSON 成交证据（主归因）。路径按终端隔离注入，绝不共用固定文件。
        self.evidence_path = evidence_path
        # {batch_id: byte_offset} 断点续传游标；daemon 存活期间内存持有，
        # 生产可由调用方注入持久化 dict（重启后从 DB/文件恢复 offset）。
        self.evidence_offsets = evidence_offsets if evidence_offsets is not None else {}
        # PR-1D：offset 持久化路径。给定时构造时加载、每次更新后原子落盘, 重启严格续传;
        # 未给定时退化为纯内存 dict（兼容测试与旧调用方）。
        self.evidence_offsets_path = evidence_offsets_path
        if self.evidence_offsets_path and os.path.exists(self.evidence_offsets_path):
            try:
                with open(self.evidence_offsets_path, "r", encoding="utf-8") as f:
                    loaded = json.load(f)
                if isinstance(loaded, dict):
                    self.evidence_offsets.update(
                        {str(k): int(v) for k, v in loaded.items() if str(v).lstrip("-").isdigit()})
            except Exception as exc:
                log.warning("load evidence offsets failed (%s): %s", self.evidence_offsets_path, exc)
        # 1.8A：F4 全核销后触发 EA WAL 收口的回调（由 service 注入真实 controller）。
        self.wal_complete_cb = wal_complete_cb

    def get_evidence_offset(self, batch_id: str) -> int:
        return int(self.evidence_offsets.get(batch_id, 0))

    def set_evidence_offset(self, batch_id: str, offset: int):
        """更新 offset 并（若配置持久化路径）原子落盘。加载时已合并初始值。"""
        self.evidence_offsets[batch_id] = int(offset)
        if self.evidence_offsets_path:
            try:
                tmp = self.evidence_offsets_path + ".tmp"
                with open(tmp, "w", encoding="utf-8") as f:
                    json.dump(self.evidence_offsets, f)
                    f.flush()
                    os.fsync(f.fileno())
                os.replace(tmp, self.evidence_offsets_path)
            except Exception as exc:
                log.warning("persist evidence offsets failed (%s): %s",
                            self.evidence_offsets_path, exc)

    def positions_get(self, ticket: int):
        with self.lock:
            try:
                poss = self.mt5.positions_get(ticket=ticket)
            except Exception:
                return None
        if not poss:
            return []
        out = []
        for p in poss:
            # MT5 位置对象属性访问；测试注入的 dict 走 .get
            vol = getattr(p, "volume", None)
            if vol is None and isinstance(p, dict):
                vol = p.get("volume", 0.0)
            out.append({"ticket": ticket, "volume": float(vol or 0.0)})
        return out

    def close_deals(self, identifier: int):
        """查本 identifier 的平仓 deal（DEAL_ENTRY_OUT），转 F4 DealEvidence 可识别的 dict。"""
        with self.lock:
            try:
                deals = self.mt5.history_deals_get()
            except Exception:
                return []
        if not deals:
            return []
        out = []
        for d in deals:
            entry = getattr(d, "entry", None)
            if entry is None and isinstance(d, dict):
                entry = d.get("entry")
            if int(entry or -1) != 1:   # DEAL_ENTRY_OUT = 1
                continue
            pos_id = getattr(d, "position_id", None)
            if pos_id is None and isinstance(d, dict):
                pos_id = d.get("position_id")
            if int(pos_id or 0) != int(identifier):
                continue
            gv = lambda name, default=0: (
                getattr(d, name, default) if not isinstance(d, dict) else d.get(name, default))
            out.append({
                "deal_ticket": int(gv("ticket", 0)),
                "deal_time_msc": int(gv("time_msc", 0)),
                "deal_entry": 1,
                "deal_type": int(gv("type", 1)),
                "deal_volume": float(gv("volume", 0.0)),
                "deal_volume_units": 0,   # F4 按 deal_volume+step 由 record_deal 处理
                "deal_position_id": int(pos_id),
                "terminal_request_id": int(gv("request_id", 0)),
                "order_ticket": int(gv("order", 0)) or None,
            })
        return out


class F3ExecutorService:
    """PR-1/1.1: 内嵌在 worker 进程内的 F3 执行服务。

    解决「独立 daemon 未常驻 / 手动启动报 No module named app / EXE 路径不一致」
    导致的平仓全丢。MT5 持仓与成交查询必须复用 worker 的 mt5 + mt5_lock
    （由 mt5_ctx 注入），绝不另开 MT5 连接。
    """

    def __init__(self, *, db_path: str, stop_event, mt5_ctx=None,
                 interval: float = 0.5, ctl_factory=None, heartbeat_path: str = "",
                 terminal_id: str = ""):
        self.db_path = db_path
        self.stop_event = stop_event
        self.mt5_ctx = mt5_ctx
        self.interval = interval
        self.ctl_factory_hook = ctl_factory
        self.db = None
        self._thread = None
        self.last_error = ""
        self.ea_state = "UNKNOWN"
        # PR-1D 健康门禁：心跳文件路径。给定时每轮 poll 写一次；controller CLAIM 前读它。
        # PR-1E：若未显式给 heartbeat_path, 用统一规则按 db_path+terminal_id 推导,
        # 保证与 controller CLAIM 前门禁读取的路径完全一致。
        # terminal_id 优先显式注入, 回退 mt5_ctx.terminal_id（仍为空则 fail-closed）。
        self.terminal_id = str(terminal_id or getattr(mt5_ctx, "terminal_id", "") or "")
        self.heartbeat_path = heartbeat_path or heartbeat_path_for(self.db_path, self.terminal_id)
        # PR-1E：连续 poll 异常计数——超过阈值即使线程还活着也判不健康（区分存活与健康）。
        self._consecutive_errors = 0
        self._max_consecutive_errors = 3

    def _build_ctl_factory(self, db):
        base = build_ctl_factory(db)
        if self.mt5_ctx is not None:
            base.mt5_ctx = self.mt5_ctx
        if self.ctl_factory_hook is not None:
            base = self.ctl_factory_hook(base)
        # 1.8A：给 MT5 上下文挂 WAL 完成回调——F4 全核销后用它构造 controller 发
        # CMD_BATCH_COMPLETE，让 EA 归档 WAL 回 IDLE（解除旧 SUBMITTED 冻结）。
        # 只发状态命令、不下单；失败不改变 DB 核销结果。
        if self.mt5_ctx is not None and getattr(self.mt5_ctx, "wal_complete_cb", None) is None:
            def _wal_complete(batch_id):
                tickets = collect_batch_tickets(db, batch_id)
                if not tickets:
                    return {"ok": False, "reason": "no tickets for complete"}
                ctl = base(batch_id, _targets_from_tickets(tickets))
                return ctl.complete_wal()
            self.mt5_ctx.wal_complete_cb = _wal_complete
        return base

    def start(self):
        import threading
        # PR-1C 单实例：worker 重连/MT5 重试时不得重复起轮询线程（否则两个执行者
        # 争同一批次的 CAS、重复握手、F4 双写）。已存活则直接复用，不重复启动。
        if self._thread is not None and self._thread.is_alive():
            log.info("F3 executor service already running, skip duplicate start")
            return self._thread
        self._thread = threading.Thread(
            target=self._run, name="f3-executor", daemon=True)
        self._thread.start()
        return self._thread

    def _write_heartbeat(self, *, alive: bool | None = None):
        """PR-1D/PR-1E：周期写心跳（身份+DB路径+时间戳+健康）。原子替换, fail-soft。
        PR-1E：alive 反映"执行健康"而非"线程存活"——连续 poll 异常超阈值 → alive=False。
        """
        if not self.heartbeat_path:
            return
        try:
            tid = self.terminal_id or str(getattr(self.mt5_ctx, "terminal_id", "") or "")
            healthy = self._consecutive_errors < self._max_consecutive_errors
            is_alive = healthy if alive is None else alive
            rec = {
                "ts": time.time(),
                "terminal_id": tid,
                "db_path": os.path.abspath(self.db_path),
                "alive": bool(is_alive),
                "healthy": bool(healthy),
                "consecutive_errors": self._consecutive_errors,
                "last_error": self.last_error,
            }
            tmp = self.heartbeat_path + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(rec, f, ensure_ascii=False)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp, self.heartbeat_path)
        except Exception as exc:
            log.warning("write F3 heartbeat failed: %s", exc)

    def _run(self):
        from app.database.db import Database
        try:
            self.db = Database(self.db_path)
        except Exception as exc:
            self.last_error = f"db open failed: {exc}"
            log.exception("F3 executor service db open failed")
            self._write_heartbeat(alive=False)  # PR-1E：启动失败明确标记不健康
            return
        log.info("F3 executor service started, db=%s", self.db_path)
        ctl_factory = self._build_ctl_factory(self.db)
        # PR-1E：给门禁注入身份元数据（terminal_id/db_path）, 与心跳内容同源比对。
        # terminal_id 必须来自显式注入或 mt5_ctx, 绝不留空（否则 fail-closed 挡住所有 CLAIM）。
        ctl_factory.heartbeat_db_path = self.db_path
        ctl_factory.heartbeat_terminal_id = self.terminal_id
        try:
            while not self.stop_event.is_set():
                self._write_heartbeat()
                try:
                    poll_batch(self.db, ctl_factory, heartbeat_path=self.heartbeat_path,
                               strict=True, expected_terminal_id=self.terminal_id)
                    self._consecutive_errors = 0  # 成功一轮清零
                except Exception as exc:
                    self._consecutive_errors += 1
                    self.last_error = f"{type(exc).__name__}: {exc}"
                    log.exception("F3 executor poll failed (consecutive=%d)",
                                  self._consecutive_errors)
                    self._write_heartbeat()  # 立即落盘不健康状态, 门禁下轮即刻生效
                self.stop_event.wait(self.interval)
        finally:
            try:
                self.db.close()
            except Exception:
                pass
            self._write_heartbeat(alive=False)  # PR-1E：停止时明确标记不健康
            log.info("F3 executor service stopped")


def build_ctl_factory(db):
    """构造 F3 握手链 controller 工厂（供独立 main 与内嵌 service 共用）。"""
    def ctl_factory(batch_id, targets):
        # 延迟 import：F3 握手链在 f1_batch_close，仅执行器需要
        sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(
            os.path.abspath(__file__))), "f1_batch_close"))
        from f2_shm_channel import WindowsBackend, BatchChannel
        from f3_link import BatchLinkController
        from f1_db import Repo as F1Repo
        from app.fullclose_arbiter import F3_ACTOR_ID
        backend = WindowsBackend()
        ch = BatchChannel(backend)
        repo = F1Repo(db)
        tid = db.query_one(
            "SELECT terminal_id FROM batch_close_tickets "
            "WHERE batch_id=? LIMIT 1", (batch_id,))
        real_tid = tid["terminal_id"] if tid else ""
        if not real_tid:
            raise RuntimeError("batch has no terminal_id (identity fail-closed)")
        return BatchLinkController(ch, db, repo, batch_id, real_tid,
                                   F3_ACTOR_ID, targets)
    return ctl_factory


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", default=None, help="copier.db 路径")
    ap.add_argument("--interval", type=float, default=0.5, help="轮询秒")
    ap.add_argument("--once", action="store_true", help="只跑一轮后退出（诊断用）")
    args = ap.parse_args()

    from app.database.db import Database
    db_path = args.db or os.path.join(
        os.environ.get("LOCALAPPDATA", ""), "TradingCopier", "data", "copier.db")
    db = Database(db_path)
    ctl_factory = build_ctl_factory(db)
    log.info("F3 executor (standalone diagnostic mode), db=%s", db_path)
    while True:
        try:
            poll_batch(db, ctl_factory)
        except Exception:
            log.exception("poll error")
        if args.once:
            break
        time.sleep(args.interval)
    db.close()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s %(levelname)s %(message)s")
    main()
