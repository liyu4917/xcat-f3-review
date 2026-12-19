# -*- coding: utf-8 -*-
"""
F4 · 对账恢复测试（F0 §7.1 / §9 / §15）

覆盖：
- 六维归因：client_intent_id→terminal_request_id→deal 映射回溯才入账（§9.1）
- 历史基线：deal_ticket <= baseline 的历史成交不计入本批（§9.2）
- 完成判定：达标+持仓空→RECONCILED/CLOSED_BY_BATCH；不足→UNKNOWN（§9.3）
- 外部成交隔离：VERIFIED/AMBIGUOUS 不伪装本批；五态 final_state（§9.4）
- deal 去重：同 (terminal_id,deal_ticket) UPDATE 不 INSERT（P1-2）
- 崩溃恢复：三分支不重发；同一 client_intent_id 调用 ≤1（§7.1/P0-A2）
- 批次收口：部分 UNKNOWN 不报整批完成（§4.4）

运行：python -m pytest test_f4_reconcile.py -q
"""
import pytest

from f1_db import Database, Repo
from f1_handoff import BatchHandoff, new_uuid
from f4_reconcile import (
    Reconciler, DealEvidence, ExternalEvidence, PositionSnapshot,
    NoEvidenceError, ReconcileError,
    FS_CLOSED_BY_BATCH, FS_PARTIAL_BY_BATCH, FS_CLOSED_EXTERNALLY,
    FS_PARTIAL_EXTERNALLY, FS_UNKNOWN,
    CORR_VERIFIED, CORR_AMBIGUOUS,
)
from test_f1_handoff import make_target

TID = "TERM-A"
BATCH = "b-0001"
CID = "c-00000000-0000-0000-0000-000000000001"


@pytest.fixture
def env():
    db = Database(":memory:")
    repo = Repo(db)
    repo.ensure_fence(TID)
    return db, repo


def setup_submitted(env, ticket=111, identifier=1001, units=10, baseline=None):
    """推进到已提交并落 terminal_request 映射，返回 (h, info, cid, request_id)。"""
    db, repo = env
    target = make_target(ticket, identifier, units)
    baseline_deals = {ticket: baseline} if baseline is not None else None
    h = BatchHandoff(repo, BATCH, TID, new_uuid())
    h.prepare([target], baseline_deals=baseline_deals)
    h.ack_persisted(ticket)
    seq = h.commit_all()[ticket]
    epoch = h.issue_grant(ticket, seq)
    h.submit_intent(ticket, CID, seq, epoch)
    h.mark_call_attempted(ticket, CID, seq, epoch)
    req = 99001
    h.submit_to_mt(ticket, CID, lambda t, c: "sent", req, 88001, retcode=0)
    return h, dict(lv=h.lease_version_of(ticket), seq=seq, epoch=epoch), CID, req


def snap(ticket=111, remaining=0, now=10_000, observed=None, max_age=5_000):
    return PositionSnapshot(
        observed_at_ms=observed if observed is not None else now,
        position_ticket=ticket, remaining_units=remaining,
        max_age_ms=max_age, now_ms=now)


def deal(req, ticket=990, units=10, dt=5000, dtype=1, pos_id=1001):
    return DealEvidence(
        deal_ticket=ticket, deal_time_msc=dt, deal_entry=0, deal_type=dtype,
        deal_volume=units * 0.01, deal_volume_units=units, deal_position_id=pos_id,
        terminal_request_id=req, order_ticket=88001)


# ============================================================ ① 六维归因正例

def test_deal_attributed_via_mapping_and_closed(env):
    db, repo = env
    h, info, cid, req = setup_submitted(env)
    r = Reconciler(db, repo)
    assert r.record_deal(BATCH, TID, 111, deal(req, ticket=990, units=10)) == "INSERTED"
    v = r.reconcile_ticket(BATCH, TID, 111, snap(111, remaining=0))
    assert v.final_state == FS_CLOSED_BY_BATCH
    assert v.action == "RECONCILED"
    assert v.filled_units == 10 and v.remaining_units == 0 and v.deal_count == 1
    assert v.client_intent_id == cid


def test_deal_wrong_terminal_request_rejected(env):
    """terminal_request_id 无法映射回本批 client_intent_id → 拒绝归因。"""
    db, repo = env
    setup_submitted(env)
    r = Reconciler(db, repo)
    with pytest.raises(NoEvidenceError):
        r.record_deal(BATCH, TID, 111, deal(99999, ticket=990, units=10))  # 未映射的 req


# ============================================================ ② 历史基线过滤

def test_historical_deal_before_baseline_excluded(env):
    """开批前的历史 deal（<=baseline）不得累计到本批（§9.2）。"""
    db, repo = env
    setup_submitted(env, baseline=500)
    r = Reconciler(db, repo)
    with pytest.raises(NoEvidenceError):
        r.record_deal(BATCH, TID, 111, deal(99001, ticket=400, units=10))  # 400 <= 500
    # 只有 >baseline 的 deal 能入账
    assert r.record_deal(BATCH, TID, 111, deal(99001, ticket=600, units=10)) == "INSERTED"
    v = r.reconcile_ticket(BATCH, TID, 111, snap(111, 0))
    assert v.final_state == FS_CLOSED_BY_BATCH and v.deal_count == 1


def test_baseline_from_db_after_restart(env):
    """重启后直接读 DB 基线，不重算（§9.2）。"""
    db, repo = env
    setup_submitted(env, baseline=777)
    # 新 Reconciler 实例模拟重启
    r2 = Reconciler(db, Repo(db))
    t = r2._ticket(BATCH, TID, 111)
    assert int(t["baseline_deal_ticket"]) == 777


# ============================================================ ③ 完成判定五态

def test_partial_by_batch_keeps_unknown(env):
    db, repo = env
    setup_submitted(env, units=10)
    r = Reconciler(db, repo)
    r.record_deal(BATCH, TID, 111, deal(99001, ticket=990, units=4))  # 只平 4/10
    v = r.reconcile_ticket(BATCH, TID, 111, snap(111, remaining=6))
    assert v.final_state == FS_PARTIAL_BY_BATCH
    assert v.action == "KEEP_UNKNOWN"
    assert v.filled_units == 4 and v.remaining_units == 6


def test_no_evidence_stays_unknown(env):
    db, repo = env
    setup_submitted(env)
    r = Reconciler(db, repo)
    v = r.reconcile_ticket(BATCH, TID, 111, snap(111, 0))  # 持仓空但无 deal 证据
    assert v.final_state == FS_UNKNOWN and v.action == "KEEP_UNKNOWN"


def test_stale_snapshot_fail_closed(env):
    """持仓快照过期 → 无法核验 → 不判完成（fail-closed）。"""
    db, repo = env
    setup_submitted(env)
    r = Reconciler(db, repo)
    r.record_deal(BATCH, TID, 111, deal(99001, ticket=990, units=10))
    v = r.reconcile_ticket(BATCH, TID, 111, snap(111, 0, now=10_000, observed=1_000))
    assert v.final_state == FS_UNKNOWN and v.action == "KEEP_UNKNOWN"
    assert "stale" in v.reason


def test_missing_snapshot_fail_closed(env):
    db, repo = env
    setup_submitted(env)
    r = Reconciler(db, repo)
    r.record_deal(BATCH, TID, 111, deal(99001, ticket=990, units=10))
    v = r.reconcile_ticket(BATCH, TID, 111, None)
    assert v.final_state == FS_UNKNOWN and "missing" in v.reason


# ============================================================ ④ 外部成交隔离

def test_closed_externally_not_faked_as_batch(env):
    """外部 VERIFIED 平掉全部，不能算成本批 CLOSED_BY_BATCH（§9.4）。"""
    db, repo = env
    setup_submitted(env)
    r = Reconciler(db, repo)
    r.record_external(TID, 111, ExternalEvidence(
        deal_ticket=700, deal_volume_units=10, source="PYTHON_CLOSE",
        observed_at=4000, correlation_status=CORR_VERIFIED))
    v = r.reconcile_ticket(BATCH, TID, 111, snap(111, 0))
    assert v.final_state == FS_CLOSED_EXTERNALLY
    assert v.filled_units == 0 and v.external_units == 10  # 本批成交量=0


def test_partial_reduced_externally(env):
    db, repo = env
    setup_submitted(env, units=10)
    r = Reconciler(db, repo)
    r.record_deal(BATCH, TID, 111, deal(99001, ticket=990, units=6))  # 本批平 6
    r.record_external(TID, 111, ExternalEvidence(
        deal_ticket=701, deal_volume_units=4, source="MANUAL",
        observed_at=4000, correlation_status=CORR_VERIFIED))
    v = r.reconcile_ticket(BATCH, TID, 111, snap(111, 0))
    assert v.final_state == FS_PARTIAL_EXTERNALLY
    assert v.filled_units == 6 and v.external_units == 4


def test_ambiguous_external_not_counted(env):
    """AMBIGUOUS 外部证据不猜测、不计入成交量。"""
    db, repo = env
    setup_submitted(env)
    r = Reconciler(db, repo)
    r.record_external(TID, 111, ExternalEvidence(
        deal_ticket=702, deal_volume_units=10, source="UNKNOWN_EA",
        observed_at=4000, correlation_status=CORR_AMBIGUOUS))
    ext = r._external_units(TID, 111)
    assert ext == 0  # AMBIGUOUS 不计
    v = r.reconcile_ticket(BATCH, TID, 111, snap(111, 0))
    assert v.final_state == FS_UNKNOWN


def test_external_never_enters_batch_deals(env):
    db, repo = env
    setup_submitted(env)
    r = Reconciler(db, repo)
    r.record_external(TID, 111, ExternalEvidence(
        deal_ticket=703, deal_volume_units=5, source="PYTHON_CLOSE",
        observed_at=4000, correlation_status=CORR_VERIFIED))
    rows = db.query("SELECT * FROM batch_close_deals WHERE deal_ticket=703")
    assert len(rows) == 0  # 外部成交绝不进本批成交表
    assert len(db.query("SELECT * FROM external_close_events WHERE deal_ticket=703")) == 1


# ============================================================ ⑤ deal 去重（P1-2）

def test_duplicate_deal_updates_not_inserts(env):
    db, repo = env
    setup_submitted(env)
    r = Reconciler(db, repo)
    e = deal(99001, ticket=990, units=10)
    assert r.record_deal(BATCH, TID, 111, e) == "INSERTED"
    assert r.record_deal(BATCH, TID, 111, e) == "UPDATED"
    assert len(db.query("SELECT * FROM batch_close_deals WHERE deal_ticket=990")) == 1


def test_duplicate_external_updates_not_inserts(env):
    db, repo = env
    setup_submitted(env)
    r = Reconciler(db, repo)
    e = ExternalEvidence(deal_ticket=704, deal_volume_units=5,
                         source="PYTHON_CLOSE", observed_at=4000)
    assert r.record_external(TID, 111, e) == "INSERTED"
    assert r.record_external(TID, 111, e) == "UPDATED"
    assert len(db.query("SELECT * FROM external_close_events WHERE deal_ticket=704")) == 1


# ============================================================ ⑥ 崩溃恢复不重发

def test_recover_has_terminal_result_reconcile_only(env):
    db, repo = env
    setup_submitted(env)  # 已落 terminal_request 映射
    r = Reconciler(db, repo)
    res = r.recover_intent(BATCH, TID, 111)
    assert res["verdict"] == "HAS_TERMINAL_RESULT"
    assert res["action"] == "RECONCILE_ONLY"
    assert res["client_intent_id"] == CID


def test_recover_inflight_no_resubmit(env):
    """授权已消耗(call_attempted=1)但无 result → IN_FLIGHT，禁止重发。"""
    db, repo = env
    target = make_target()
    h = BatchHandoff(repo, BATCH, TID, new_uuid())
    h.prepare([target])
    h.ack_persisted(111)
    seq = h.commit_all()[111]
    epoch = h.issue_grant(111, seq)
    h.submit_intent(111, CID, seq, epoch)
    h.mark_call_attempted(111, CID, seq, epoch)  # 授权已提交但未 submit_to_mt
    r = Reconciler(db, repo)
    res = r.recover_intent(BATCH, TID, 111)
    assert res["verdict"] == "IN_FLIGHT_RECONCILING"
    assert "NO_RESUBMIT" in res["action"]


def test_recover_no_call_authorization_must_not_call(env):
    db, repo = env
    target = make_target()
    h = BatchHandoff(repo, BATCH, TID, new_uuid())
    h.prepare([target]); h.ack_persisted(111)
    seq = h.commit_all()[111]; epoch = h.issue_grant(111, seq)
    h.submit_intent(111, CID, seq, epoch)  # 仅登记意图，未授权
    r = Reconciler(db, repo)
    res = r.recover_intent(BATCH, TID, 111)
    assert res["verdict"] == "NO_CALL_AUTHORIZATION"
    assert res["action"] == "MUST_NOT_CALL"


def test_no_intent_nothing_to_recover(env):
    db, repo = env
    r = Reconciler(db, repo)
    assert r.recover_intent(BATCH, TID, 111)["verdict"] == "NO_INTENT"


def test_same_intent_mapping_at_most_one(env):
    db, repo = env
    setup_submitted(env)
    r = Reconciler(db, repo)
    assert r.assert_no_resubmit(TID, CID) is True


# ============================================================ ⑦ 批次收口

def test_batch_not_closed_when_one_ticket_unknown(env):
    db, repo = env
    setup_submitted(env, ticket=111, units=10)
    # 第二个 ticket 无任何证据
    target2 = make_target(ticket=222, identifier=1002, units=10)
    # 用同一 handoff 追加不现实；直接构造第二个 ticket 行
    with db.tx() as cur:
        cur.execute(
            "INSERT INTO batch_close_tickets(batch_id, terminal_id, position_ticket, "
            "position_identifier, mapping_id, target_volume, volume_step, target_volume_units, "
            "owner_state, lease_version) VALUES(?,?,?,?,?,?,?,?,?,?)",
            (BATCH, TID, 222, 1002, 78, 0.1, 0.01, 10, "EXECUTE_GRANTED", 1))
    r = Reconciler(db, repo)
    verdicts = r.reconcile_batch(BATCH, TID, {111: snap(111, 0)})
    assert len(verdicts) == 2
    order = db.query_one("SELECT batch_state FROM batch_close_orders WHERE batch_id=?", (BATCH,))
    assert order["batch_state"] != "RECONCILED"  # 部分 UNKNOWN 不报整批完成


def test_all_reconciled_closes_batch(env):
    db, repo = env
    setup_submitted(env, ticket=111, units=10)
    r = Reconciler(db, repo)
    r.record_deal(BATCH, TID, 111, deal(99001, ticket=990, units=10))
    verdicts = r.reconcile_batch(BATCH, TID, {111: snap(111, 0)})
    assert all(v.action == "RECONCILED" for v in verdicts)
    order = db.query_one("SELECT batch_state FROM batch_close_orders WHERE batch_id=?", (BATCH,))
    assert order["batch_state"] == "RECONCILED"


# ============================================================ ⑧ 铁律断言

def test_reconciler_never_calls_order_api(env):
    """源码级铁律：F4 模块不得调用任何下单接口（AST 检查实际调用，不含注释/文档）。"""
    import ast
    import inspect
    import f4_reconcile
    tree = ast.parse(inspect.getsource(f4_reconcile))
    banned = {"OrderSend", "OrderSendAsync", "order_send", "submit_to_mt"}
    called = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Call):
            f = node.func
            name = f.id if isinstance(f, ast.Name) else (f.attr if isinstance(f, ast.Attribute) else None)
            if name:
                called.add(name)
    hit = called & banned
    assert not hit, f"F4 模块不得包含下单调用: {hit}"


# ============================================================ ⑨ 对抗：跨ticket误归因

def test_deal_from_other_ticket_cannot_be_attributed(env):
    """deal 的 req 映射到 ticket A 的 intent，记到 ticket B 必须拒绝（P0-A1 每目标独立 cid）。"""
    from test_f1_handoff import make_target as mt
    db, repo = env
    # ticket A 提交并落映射
    setup_submitted(env, ticket=111, identifier=1001)
    # ticket B：仅推进到有 intent（不同 cid），无 result 映射
    t2 = mt(222, 1002, 10)
    h2 = BatchHandoff(repo, "b-0002", TID, new_uuid())
    # b-0002 需独立建批；用直接 SQL 构造 intent 更简单
    with db.tx() as cur:
        cur.execute(
            "INSERT INTO batch_close_orders(batch_id, source_id, master_login, source_epoch, "
            "trigger_event_key, direction, batch_state, created_at_ms) "
            "VALUES('b-0002','s',0,'e2','trig2','ALL','EXECUTING',1000)")
        cur.execute(
            "INSERT INTO batch_close_tickets(batch_id, terminal_id, position_ticket, "
            "position_identifier, mapping_id, target_volume, volume_step, target_volume_units, "
            "baseline_deal_ticket, owner_state, lease_version) "
            "VALUES('b-0002',?,222,1002,78,0.1,0.01,10,NULL,'EXECUTE_GRANTED',1)", (TID,))
        cur.execute(
            "INSERT INTO batch_close_submit_intents(batch_id, terminal_id, position_ticket, "
            "client_intent_id, grant_seq, lease_version, emergency_epoch, intent_state, "
            "call_attempted, created_at_ms) "
            "VALUES('b-0002',?,222,'cid-ticket-b',1,1,0,'SUBMITTED',1,1000)", (TID,))
    r = Reconciler(db, repo)
    # A 的 req=99001，试图记到 B → B 的 cid 映射不到该 req → 拒绝
    with pytest.raises(NoEvidenceError):
        r.record_deal("b-0002", TID, 222, deal(99001, ticket=995, units=10))


def test_external_partial_but_position_still_open_stays_unknown(env):
    """外部量达标但持仓仍非空 → 证据与持仓矛盾 → UNKNOWN，不猜测。"""
    db, repo = env
    setup_submitted(env, units=10)
    r = Reconciler(db, repo)
    r.record_external(TID, 111, ExternalEvidence(
        deal_ticket=705, deal_volume_units=10, source="PYTHON_CLOSE",
        observed_at=4000, correlation_status=CORR_VERIFIED))
    v = r.reconcile_ticket(BATCH, TID, 111, snap(111, remaining=3))  # 声称还有 3 手
    assert v.final_state == FS_UNKNOWN and v.action == "KEEP_UNKNOWN"
