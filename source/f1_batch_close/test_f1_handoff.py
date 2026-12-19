# -*- coding: utf-8 -*-
"""
F1 · 三阶段交接 + 两步提交边界测试（§16 第 2/4/9 项）

覆盖：
- 全链路状态推进 + lease_version 恒定（AC-02/03, T07, AC-14）
- 意图登记与调用授权两步事务；调用次数 ≤1（AC-18~21）
- 条件更新第二次必失败；grant_seq 终端级严格递增（T37, 9项）
- EMERGENCY 围栏竞态三场景 + 崩溃恢复不重发（F22/F24, AC-04/05/13~15）
- 高权限重授权单事务 + 审计不可变（P1-7, AC-22/23）

运行：python -m pytest test_f1_handoff.py -q
"""
import pytest

from f1_db import (
    Database, Repo,
    HandoffError, ConflictDenied, StaleLeaseRejected, FenceRejected, CallAttemptRejected, ReauthorizationRejected,
    CH_EA_BATCH, CH_PYTHON_TICKET,
    LS_HANDED_OFF, LS_PREPARED, LS_OWNERSHIP_COMMITTED, LS_EXECUTE_GRANTED,
    LS_RELEASED, LS_CONFLICT_SKIP,
    FENCE_NORMAL, FENCE_EMERGENCY,
    volume_to_units, validate_volume_bounds,
)
from f1_handoff import BatchHandoff, new_uuid

TID = "TERM-A"
BATCH = "b-0001"


def make_target(ticket=111, identifier=1001, units=10, mapping_id=77):
    return {
        "ticket": ticket, "identifier": identifier, "mapping_id": mapping_id,
        "symbol": "XAUUSD", "side": "SELL", "volume": units * 0.01,
        "step": 0.01, "units": units, "remaining_units": units, "snapshot_version": 1,
    }


@pytest.fixture
def env():
    db = Database(":memory:")
    repo = Repo(db)
    repo.ensure_fence(TID)
    return db, repo


def drive_to_granted(db, repo, targets=None, batch_id=BATCH, owner=None):
    """把批次推进到 EXECUTE_GRANTED，返回 (handoff, ticket->(lv, seq, epoch, cid))。"""
    targets = targets or [make_target()]
    owner = owner or new_uuid()
    h = BatchHandoff(repo, batch_id, TID, owner)
    h.prepare(targets)
    for t in targets:
        ticket = t["ticket"]
        h.ack_persisted(ticket)
    seqs = h.commit_all()
    info = {}
    for t in targets:
        ticket = t["ticket"]
        epoch = h.issue_grant(ticket, seqs[ticket])
        info[ticket] = (h.lease_version_of(ticket), seqs[ticket], epoch, new_uuid())
    return h, info


# ============================================================ ① 全链路 + lease 恒定

def test_full_chain_state_progression_and_lease_constant(env):
    db, repo = env
    h, info = drive_to_granted(db, repo)
    ticket = 111
    lv, seq, epoch, cid = info[ticket]

    # 三阶段后仍是 EXECUTE_GRANTED，lease 全程 =1
    st = h.ticket_state(ticket)
    assert st["owner_state"] == LS_EXECUTE_GRANTED
    assert st["grant_state"] == "EXECUTE_GRANTED"
    assert h.lease_version_of(ticket) == lv == 1

    # 两步提交：意图登记（仅 intents 行，call_attempted=0）
    h.submit_intent(ticket, cid, seq, epoch)
    intent = db.query_one("SELECT * FROM batch_close_submit_intents WHERE batch_id=?", (BATCH,))
    assert intent["call_attempted"] == 0
    assert intent["intent_state"] == "COMMITTED"
    # 未获调用授权前不得下单
    with pytest.raises(CallAttemptRejected):
        h.submit_to_mt(ticket, cid, lambda *a: "SHOULD_NOT_CALL", 9001, 9001)

    # 调用授权
    h.mark_call_attempted(ticket, cid, seq, epoch)
    intent = db.query_one("SELECT * FROM batch_close_submit_intents WHERE batch_id=?", (BATCH,))
    assert intent["call_attempted"] == 1
    assert intent["intent_state"] == "CALL_AUTHORIZED"

    # lease_version 仍恒定
    assert h.lease_version_of(ticket) == 1

    # 下单（只调一次）
    calls = []
    h.submit_to_mt(ticket, cid, lambda t, c: calls.append((t, c)) or "SENT", 9001, 9001)
    assert calls == [(ticket, cid)]
    st = h.ticket_state(ticket)
    assert st["submit_state"] == "LOCAL_SUBMITTED"
    assert h.lease_version_of(ticket) == 1


# ============================================================ ② 两步边界 + 调用次数 ≤1

def test_call_attempt_is_one_shot(env):
    db, repo = env
    h, info = drive_to_granted(db, repo)
    ticket = 111
    lv, seq, epoch, cid = info[ticket]
    h.submit_intent(ticket, cid, seq, epoch)
    h.mark_call_attempted(ticket, cid, seq, epoch)

    # 第二次调用授权必失败（条件更新 rowcount=0）
    with pytest.raises(CallAttemptRejected):
        h.mark_call_attempted(ticket, cid, seq, epoch)
    # 同一 client_intent_id 不能登记第二个意图（终端唯一）
    with pytest.raises(Exception):
        h.submit_intent(ticket, new_uuid(), seq, epoch)


# ============================================================ ③ grant_seq 严格递增（禁止 MAX()+1）

def test_grant_seq_strictly_increasing(env):
    db, repo = env
    seqs = [repo.next_grant_seq(TID) for _ in range(50)]
    assert seqs == list(range(1, 51))
    assert len(set(seqs)) == 50


def test_commit_ownership_allocates_grant_seq_in_same_tx(env):
    db, repo = env
    targets = [make_target(111 + i, 1001 + i) for i in range(5)]
    h, info = drive_to_granted(db, repo, targets)
    seqs = sorted(v[1] for v in info.values())
    assert seqs == [1, 2, 3, 4, 5]
    # 租约 max_grant_seq 与 ticket grant_seq 一致
    for ticket, (lv, seq, epoch, cid) in info.items():
        lease = db.query_one("SELECT max_grant_seq FROM position_close_leases WHERE terminal_id=? AND position_ticket=?",
                             (TID, ticket))
        assert lease["max_grant_seq"] == seq


# ============================================================ ④ 六元 + fence 守卫

def test_verify_grant_rejects_wrong_sixtuple(env):
    db, repo = env
    h, info = drive_to_granted(db, repo)
    lv, seq, epoch, cid = info[111]
    # 正确六元通过
    assert repo.verify_grant(TID, 111, 1001, BATCH, lv, seq, epoch)
    # lease_version 错 → Stale
    with pytest.raises(StaleLeaseRejected):
        repo.verify_grant(TID, 111, 1001, BATCH, lv + 1, seq, epoch)
    # grant_seq 错 → Stale
    with pytest.raises(StaleLeaseRejected):
        repo.verify_grant(TID, 111, 1001, BATCH, lv, seq + 1, epoch)
    # identifier 错 → Stale
    with pytest.raises(StaleLeaseRejected):
        repo.verify_grant(TID, 111, 9999, BATCH, lv, seq, epoch)


def test_fence_change_blocks_grant_and_intent(env):
    db, repo = env
    h, info = drive_to_granted(db, repo)
    lv, seq, epoch, cid = info[111]
    # 急停：epoch+1，EMERGENCY_ACTIVE
    new_epoch = repo.bump_emergency_fence(TID)
    assert new_epoch == epoch + 1
    # 旧 GRANT 六元里的 epoch 已不匹配 → FenceRejected
    with pytest.raises(FenceRejected):
        repo.verify_grant(TID, 111, 1001, BATCH, lv, seq, epoch)
    with pytest.raises(FenceRejected):
        h.submit_intent(111, cid, seq, epoch)
    # EA 提交前围栏守卫也拒绝
    with pytest.raises(FenceRejected):
        h.emergency_check_before_submit(111, cid, epoch)


# ============================================================ ⑤ EMERGENCY 竞态三场景

def test_race_emergency_wins_before_intent(env):
    """急停先提交 → 意图登记与调用授权均失败，不下单。"""
    db, repo = env
    h, info = drive_to_granted(db, repo)
    lv, seq, epoch, cid = info[111]
    repo.bump_emergency_fence(TID)          # 急停先提交
    with pytest.raises(FenceRejected):
        h.submit_intent(111, cid, seq, epoch)
    # 无 intent 行
    assert db.query_one("SELECT 1 FROM batch_close_submit_intents WHERE batch_id=?", (BATCH,)) is None


def test_race_emergency_wins_between_intent_and_call(env):
    """意图已登记但急停先于调用授权 → 授权失败、intent 保留、不下单。"""
    db, repo = env
    h, info = drive_to_granted(db, repo)
    lv, seq, epoch, cid = info[111]
    h.submit_intent(111, cid, seq, epoch)   # 意图先提交（call_attempted=0）
    repo.bump_emergency_fence(TID)          # 急停在授权前提交
    with pytest.raises(FenceRejected):
        h.mark_call_attempted(111, cid, seq, epoch)
    intent = db.query_one("SELECT * FROM batch_close_submit_intents WHERE batch_id=?", (BATCH,))
    assert intent["call_attempted"] == 0
    assert intent["intent_state"] == "COMMITTED"


def test_race_call_authorization_wins_then_emergency(env):
    """调用授权先提交 → 急停后只按映射核对、不重发、call_attempted 保持 1。"""
    db, repo = env
    h, info = drive_to_granted(db, repo)
    lv, seq, epoch, cid = info[111]
    h.submit_intent(111, cid, seq, epoch)
    h.mark_call_attempted(111, cid, seq, epoch)  # 授权先提交
    calls = []
    h.submit_to_mt(111, cid, lambda t, c: calls.append(c) or "SENT", 9100, 9100)
    repo.bump_emergency_fence(TID)               # 急停后
    # 再次授权仍失败（fence 已变，旧 GRANT epoch 不匹配 → HandoffError 即 fail-closed）；已授权的不被清零
    with pytest.raises(HandoffError):
        h.mark_call_attempted(111, cid, seq, epoch)
    intent = db.query_one("SELECT * FROM batch_close_submit_intents WHERE batch_id=?", (BATCH,))
    assert intent["call_attempted"] == 1
    assert len(calls) == 1
    # 在途请求只核对、不重发
    inflight = repo.list_inflight_intents(TID)
    # 已有 terminal_result → 不在 inflight 列表（已 SUBMITTED）
    assert all(i["client_intent_id"] != cid for i in inflight)


# ============================================================ ⑥ 崩溃恢复不重发

def test_recovery_after_call_attempt_no_result_is_inflight(env):
    """授权已提交但无结果 → UNKNOWN/IN_FLIGHT，禁止自动重发。"""
    db, repo = env
    h, info = drive_to_granted(db, repo)
    lv, seq, epoch, cid = info[111]
    h.submit_intent(111, cid, seq, epoch)
    h.mark_call_attempted(111, cid, seq, epoch)
    rec = h.recover_after_call_attempt(111, cid)
    assert rec["verdict"] == "IN_FLIGHT_RECONCILING"
    assert rec["intent"]["call_attempted"] == 1
    assert rec["terminal_result"] is None


def test_recovery_without_authorization_never_calls(env):
    """意图已登记但无调用授权 → NO_CALL_AUTHORIZATION。"""
    db, repo = env
    h, info = drive_to_granted(db, repo)
    lv, seq, epoch, cid = info[111]
    h.submit_intent(111, cid, seq, epoch)
    rec = h.recover_after_call_attempt(111, cid)
    assert rec["verdict"] == "NO_CALL_AUTHORIZATION"


def test_recovery_with_mapping_only_reconciles(env):
    """有 client_intent_id→terminal_request_id 映射 → 只恢复对账。"""
    db, repo = env
    h, info = drive_to_granted(db, repo)
    lv, seq, epoch, cid = info[111]
    h.submit_intent(111, cid, seq, epoch)
    h.mark_call_attempted(111, cid, seq, epoch)
    h.submit_to_mt(111, cid, lambda t, c: "SENT", 9200, 9200)
    rec = h.recover_after_call_attempt(111, cid)
    assert rec["verdict"] == "HAS_TERMINAL_RESULT"
    assert rec["terminal_result"]["terminal_request_id"] == 9200


# ============================================================ ⑦ 逐 ticket 仲裁冲突跳过

def test_conflict_skip_does_not_rollback_batch(env):
    db, repo = env
    # 先用 Python 通道占用 ticket 111
    now = 1
    with db.tx() as cur:
        repo._acquire_close_right(cur, TID, 111, 1001, CH_PYTHON_TICKET,
                                  "py-worker", now, "py-batch", now)
    targets = [make_target(111, 1001), make_target(222, 1002)]
    h = BatchHandoff(repo, BATCH, TID, new_uuid())
    results = h.prepare(targets)
    by_ticket = {r.ticket: r for r in results}
    assert by_ticket[111].skipped and by_ticket[111].state == LS_CONFLICT_SKIP
    assert not by_ticket[222].skipped
    # 冲突 ticket 不入活动租约，正常 ticket 入批
    assert h.ticket_state(222) is not None


# ============================================================ ⑧ 手数校验（P1-6）

def test_volume_decimal_exact_alignment():
    assert volume_to_units("0.01", "0.01") == 1
    with pytest.raises(ValueError):
        volume_to_units("0.01000000005", "0.01")
    with pytest.raises(ValueError):
        volume_to_units("0.014", "0.01")
    assert validate_volume_bounds("0.01", "0.01", "1.00", "0.01") == 1
    with pytest.raises(ValueError):
        validate_volume_bounds("1.01", "0.01", "1.00", "0.01")  # 超上界
    with pytest.raises(ValueError):
        validate_volume_bounds("0.005", "0.01", "1.00", "0.01")  # 低于下界


# ============================================================ ⑨ 审计表不可变

def test_audit_tables_immutable(env):
    db, repo = env
    # 直接插入一张审计行做触发器验证（真实字段由重授权流程写）
    with db.tx() as cur:
        cur.execute(
            "INSERT INTO close_reauthorization_decisions"
            "(decision_id, old_batch_id, old_client_intent_id, terminal_id, position_ticket, "
            " position_identifier, expected_old_owner_instance_id, expected_old_owner_epoch, "
            " expected_old_owner_state, expected_old_lease_version, expected_old_grant_seq, "
            " snapshot_id, snapshot_observed_at_ms, snapshot_ticket, snapshot_identifier, "
            " snapshot_direction, snapshot_volume_units, snapshot_hash, evidence_summary, "
            " evidence_hash, requested_by, created_at_ms) "
            "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            ("d-1", "old-b", "old-cid", TID, 111, 1001, "owner", 1, "UNKNOWN", 1, 1,
             "snap", 1, 111, 1001, "SELL", 10, "hash", "summary", "evhash", "admin", 1))
    with pytest.raises(Exception):
        with db.tx() as cur:
            cur.execute("UPDATE close_reauthorization_decisions SET reason='x' WHERE decision_id='d-1'")
    with pytest.raises(Exception):
        with db.tx() as cur:
            cur.execute("DELETE FROM close_reauthorization_decisions WHERE decision_id='d-1'")


# ============================================================ ⑩ P1-7 高权限重新授权（AC-22/AC-23）

def _setup_reauth(env, old_owner_state="UNKNOWN", call_attempted=0, with_call_evidence=False,
                  lease_drift=False, fence_changed=False, snapshot_stale=False):
    """构造重授权前置：旧批次/租约/不可变申请/APPROVED 事件。返回 (db, repo, ctx)。"""
    db, repo = env
    old_batch, old_cid = "old-batch", "old-client-intent-001"
    owner_id, owner_epoch, lv, seq = "ea-owner-1", 5, 1, 3
    now = 1_000_000
    with db.tx() as cur:
        repo._ensure_fence(cur, TID)
        repo._ensure_grant_counter(cur, TID)
        cur.execute("UPDATE terminal_grant_counters SET last_grant_seq=? WHERE terminal_id=?", (seq, TID))
        cur.execute(
            "INSERT INTO batch_close_orders(batch_id, source_id, master_login, source_epoch, trigger_event_key, direction, batch_state, created_at_ms) "
            "VALUES(?,?,?,?,?,'ALL','RECONCILED',?)",
            (old_batch, "src", 0, "e1", "old-trigger", now))
        cur.execute(
            "INSERT INTO batch_close_tickets(batch_id, terminal_id, position_ticket, position_identifier, mapping_id, symbol, side, "
            "target_volume, volume_step, target_volume_units, baseline_remaining_units, grant_state, submit_state, owner_state, lease_version, grant_seq) "
            "VALUES(?,?,?,?,?,?,?,?,?,?,?,'EXECUTE_GRANTED','CALL_AUTHORIZED',?,?,?)",
            (old_batch, TID, 111, 1001, 77, "XAUUSD", "SELL", 0.1, 0.01, 10, 10, old_owner_state, lv, seq))
        cur.execute(
            "INSERT INTO position_close_leases(terminal_id, position_ticket, position_identifier, batch_id, owner_channel, "
            "owner_instance_id, owner_epoch, lease_version, max_grant_seq, owner_state, acquired_at_ms) "
            "VALUES(?,?,?,?,'EA_BATCH',?,?,?,?,?,?)",
            (TID, 111, 1001, "drift-batch" if lease_drift else old_batch, owner_id, owner_epoch,
             lv + 1 if lease_drift else lv, seq, old_owner_state, now))
        if intent_required(call_attempted):
            cur.execute(
                "INSERT INTO batch_close_submit_intents(batch_id, terminal_id, position_ticket, client_intent_id, "
                "grant_seq, lease_version, emergency_epoch, intent_state, call_attempted, created_at_ms) "
                "VALUES(?,?,?,?,?,?,'COMMITTED',?,?,?)",
                (old_batch, TID, 111, old_cid, seq, lv, "CALL_AUTHORIZED", call_attempted, now))
        if with_call_evidence:
            cur.execute(
                "INSERT INTO intent_terminal_result_map(terminal_id, client_intent_id, terminal_request_id, order_ticket, created_at_ms) "
                "VALUES(?,?,?,?,?)", (TID, old_cid, 5555, 6666, now))
    snap_ts = now - 5000 if snapshot_stale else now
    snap_hash = repo._sha256_hex("snap-1", 111, 1001, "SELL", 10)
    decision_id = "dec-001"
    repo.insert_reauthorization_decision(
        decision_id, old_batch, old_cid, TID, 111, 1001,
        owner_id, owner_epoch, old_owner_state, lv, seq,
        "snap-1", snap_ts, 111, 1001, "SELL", 10, snap_hash,
        "evidence", repo._sha256_hex("evidence"), "admin", "test")
    repo.append_decision_event(decision_id, "APPROVED", "admin", repo._sha256_hex("evidence"))
    if fence_changed:
        repo.bump_emergency_fence(TID)  # epoch 0 -> 1，与申请时的 0 不符
    return dict(db=db, repo=repo, decision_id=decision_id, old_batch=old_batch,
                old_cid=old_cid, owner_id=owner_id, owner_epoch=owner_epoch,
                lv=lv, seq=seq, snap_hash=snap_hash, now=now)


def intent_required(call_attempted):
    # call_attempted=0 时也建意图行（模拟 intent 已登记但未授权）
    return True


def test_reauth_happy_path_single_lease_row_version_plus_one(env):
    ctx = _setup_reauth(env, old_owner_state="UNKNOWN")
    repo, d = ctx["repo"], ctx["decision_id"]
    new_seq = repo.reauthorize_after_high_privilege(
        d, 0, "new-batch-001", "ea-owner-2", 9,
        max_snapshot_age_ms=10_000, now=ctx["now"])
    # lease_version 恰好 +1，同行复用（仍只有一条租约行）
    lease = ctx["db"].query_one("SELECT * FROM position_close_leases WHERE terminal_id=? AND position_ticket=?", (TID, 111))
    assert int(lease["lease_version"]) == 2
    assert lease["batch_id"] == "new-batch-001"
    assert lease["owner_instance_id"] == "ea-owner-2"
    assert int(lease["max_grant_seq"]) == new_seq
    cnt = ctx["db"].query_one("SELECT COUNT(*) AS n FROM position_close_leases WHERE terminal_id=?", (TID,))
    assert cnt["n"] == 1
    # 旧 batch/intent 保留，新 batch 建立
    assert ctx["db"].query_one("SELECT 1 FROM batch_close_orders WHERE batch_id=?", (ctx["old_batch"],)) is not None
    assert ctx["db"].query_one("SELECT 1 FROM batch_close_orders WHERE batch_id='new-batch-001'") is not None
    # EXECUTED 事件带 new_batch_id
    ev = ctx["db"].query_one("SELECT * FROM close_reauthorization_decision_events WHERE decision_id=? AND event_type='EXECUTED'", (d,))
    assert ev["new_batch_id"] == "new-batch-001"
    # 租约历史事件
    le = ctx["db"].query_one("SELECT * FROM position_close_lease_events WHERE decision_id=?", (d,))
    assert int(le["old_lease_version"]) == 1 and int(le["new_lease_version"]) == 2


def test_reauth_decision_cannot_execute_twice(env):
    ctx = _setup_reauth(env, old_owner_state="UNKNOWN")
    repo, d = ctx["repo"], ctx["decision_id"]
    repo.reauthorize_after_high_privilege(d, 0, "new-batch-001", "ea-owner-2", 9,
                                          max_snapshot_age_ms=10_000, now=ctx["now"])
    # 第二次执行：已有 EXECUTED 事件 → 拒绝
    with pytest.raises(ReauthorizationRejected):
        repo.reauthorize_after_high_privilege(d, 0, "new-batch-002", "ea-owner-3", 10,
                                              max_snapshot_age_ms=10_000, now=ctx["now"])


def test_reauth_rejects_when_original_call_happened(env):
    ctx = _setup_reauth(env, old_owner_state="UNKNOWN", with_call_evidence=True)
    with pytest.raises(ReauthorizationRejected):
        ctx["repo"].reauthorize_after_high_privilege(
            ctx["decision_id"], 0, "new-batch-001", "ea-owner-2", 9,
            max_snapshot_age_ms=10_000, now=ctx["now"])


def test_reauth_rejects_inflight(env):
    ctx = _setup_reauth(env, old_owner_state="UNKNOWN", call_attempted=1)
    with pytest.raises(ReauthorizationRejected):
        ctx["repo"].reauthorize_after_high_privilege(
            ctx["decision_id"], 0, "new-batch-001", "ea-owner-2", 9,
            max_snapshot_age_ms=10_000, now=ctx["now"])


def test_reauth_rejects_lease_drift(env):
    ctx = _setup_reauth(env, old_owner_state="UNKNOWN", lease_drift=True)
    with pytest.raises(ReauthorizationRejected):
        ctx["repo"].reauthorize_after_high_privilege(
            ctx["decision_id"], 0, "new-batch-001", "ea-owner-2", 9,
            max_snapshot_age_ms=10_000, now=ctx["now"])


def test_reauth_rejects_fence_change(env):
    ctx = _setup_reauth(env, old_owner_state="UNKNOWN", fence_changed=True)
    with pytest.raises(FenceRejected):
        ctx["repo"].reauthorize_after_high_privilege(
            ctx["decision_id"], 0, "new-batch-001", "ea-owner-2", 9,
            max_snapshot_age_ms=10_000, now=ctx["now"])


def test_reauth_rejects_stale_snapshot(env):
    ctx = _setup_reauth(env, old_owner_state="UNKNOWN", snapshot_stale=True)
    with pytest.raises(ReauthorizationRejected):
        ctx["repo"].reauthorize_after_high_privilege(
            ctx["decision_id"], 0, "new-batch-001", "ea-owner-2", 9,
            max_snapshot_age_ms=100, now=ctx["now"])


def test_reauth_failure_rolls_back_no_released_midstate(env):
    """F26/AC-23-4/5/6：任一步失败全 ROLLBACK，租约状态不变，不留 RELEASED 中间态。"""
    ctx = _setup_reauth(env, old_owner_state="UNKNOWN", fence_changed=True)
    before = dict(ctx["db"].query_one(
        "SELECT owner_state, lease_version, batch_id, max_grant_seq FROM position_close_leases "
        "WHERE terminal_id=? AND position_ticket=?", (TID, 111)))
    with pytest.raises(FenceRejected):
        ctx["repo"].reauthorize_after_high_privilege(
            ctx["decision_id"], 0, "new-batch-001", "ea-owner-2", 9,
            max_snapshot_age_ms=10_000, now=ctx["now"])
    after = dict(ctx["db"].query_one(
        "SELECT owner_state, lease_version, batch_id, max_grant_seq FROM position_close_leases "
        "WHERE terminal_id=? AND position_ticket=?", (TID, 111)))
    assert before == after  # 完全回滚：无 RELEASED、无版本跳变
    # 也没有新 batch / 没有 EXECUTED 事件
    assert ctx["db"].query_one("SELECT 1 FROM batch_close_orders WHERE batch_id='new-batch-001'") is None
    assert ctx["db"].query_one("SELECT 1 FROM close_reauthorization_decision_events WHERE event_type='EXECUTED'") is None


def test_high_privilege_clear_fence_does_not_revive_old_grant(env):
    """R13：解除急停只置 NORMAL 不清零 epoch；旧 GRANT(epoch=0) 仍被 epoch 校验拒绝。"""
    db, repo = env
    h, info = drive_to_granted(db, repo)
    lv, seq, epoch, cid = info[111]  # epoch=0
    repo.bump_emergency_fence(TID)   # 0 -> 1
    cleared_epoch = repo.clear_emergency_fence(TID)  # 置 NORMAL，epoch 仍 1
    assert cleared_epoch == 1
    # 旧 GRANT 的 epoch=0 ≠ 当前 fence epoch=1 → 拒绝
    with pytest.raises(FenceRejected):
        repo.verify_grant(TID, 111, 1001, BATCH, lv, seq, epoch)
    with pytest.raises(FenceRejected):
        h.submit_intent(111, cid, seq, epoch)


def test_concurrent_call_attempt_one_winner(env):
    """并发同一 intent 的调用授权：RLock+BEGIN IMMEDIATE 串行化，仅一个成功，其余 fail-closed。"""
    import threading
    db, repo = env
    h, info = drive_to_granted(db, repo)
    lv, seq, epoch, cid = info[111]
    h.submit_intent(111, cid, seq, epoch)

    results = []
    barrier = threading.Barrier(8)

    def worker():
        barrier.wait()
        try:
            h.mark_call_attempted(111, cid, seq, epoch)
            results.append("WIN")
        except HandoffError:
            results.append("REJECT")

    threads = [threading.Thread(target=worker) for _ in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert results.count("WIN") == 1, f"期望恰好一个赢家，实际 {results}"
    assert results.count("REJECT") == 7
    intent = db.query_one("SELECT call_attempted FROM batch_close_submit_intents WHERE batch_id=?", (BATCH,))
    assert intent["call_attempted"] == 1


def test_concurrent_grant_seq_no_duplicate(env):
    """并发分配 grant_seq：严格递增无重复（P1-3/T37）。"""
    import threading
    db, repo = env
    seqs = []
    lock = threading.Lock()
    barrier = threading.Barrier(20)

    def worker():
        barrier.wait()
        s = repo.next_grant_seq(TID)
        with lock:
            seqs.append(s)

    threads = [threading.Thread(target=worker) for _ in range(20)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert sorted(seqs) == list(range(1, 21))
