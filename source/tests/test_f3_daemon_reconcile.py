# -*- coding: utf-8 -*-
"""R1+R2+R6 守护进程对账改造测试。

覆盖：
- ACK_RESULT 只做提交回执校验，deal_count=0 不再被判为未成交（R1）
- ticket 集合不完整/重复 → fail-fast
- 提交证据锚点落库（R1）
- 无 MT5 上下文时 reconcile fail-closed，绝不宣布 COMPLETED（R2）
- 租约精确释放：batch_id+lease_version+identifier 全匹配才放（R6）
- F4 精确释放：RECONCILED 才放、UNKNOWN 保持冻结（R6）

运行：python -m pytest tests/test_f3_daemon_reconcile.py -q
"""
import os
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "f1_batch_close"))

from app.f3_executor_daemon import (
    validate_submission_ack, persist_submit_evidence,
    reconcile_batch_with_mt5, OWNER_RECONCILING,
)


def ack(entries):
    return {"items": entries}


def item(ticket, req=99100, retcode=10009, deal_count=0, cid=None, result=0):
    return {
        "position_ticket": ticket,
        "terminal_request_id": req,
        "submit_retcode": retcode,
        "submit_result": result,
        "deal_count": deal_count,
        "client_intent_id": cid or f"cid-{ticket}-00000001",
    }


def pending(*tickets):
    return [{"position_ticket": t, "position_identifier": 1000 + t,
             "target_volume_units": 1, "volume_step": 0.01,
             "mapping_id": 0, "lease_version": 1} for t in tickets]


# ==================== R1: ACK 提交校验 ====================

def test_deal_count_zero_is_not_failure():
    """核心回归：异步下单 ACK deal_count 恒为 0，不得判为未提交。"""
    p = pending(11, 12)
    a = ack([item(11, deal_count=0), item(12, deal_count=0)])
    v = validate_submission_ack(p, a)
    assert v == {11: "SUBMITTED", 12: "SUBMITTED"}


def test_ack_ticket_set_mismatch_fails_fast():
    with pytest.raises(ValueError, match="ticket set mismatch"):
        validate_submission_ack(pending(11, 12), ack([item(11)]))


def test_ack_duplicate_ticket_fails_fast():
    with pytest.raises(ValueError, match="duplicate"):
        validate_submission_ack(pending(11), ack([item(11), item(11)]))


def test_rejected_retcode_is_unknown():
    v = validate_submission_ack(pending(11), ack([item(11, retcode=10006)]))
    assert v[11] == "SUBMIT_UNKNOWN_OR_REJECTED"


def test_zero_request_id_is_unknown():
    v = validate_submission_ack(pending(11), ack([item(11, req=0)]))
    assert v[11] == "SUBMIT_UNKNOWN_OR_REJECTED"


# ==================== R2: 无 MT5 上下文 fail-closed ====================

def test_reconcile_without_mt5_context_stays_reconciling():
    """没有 MT5 持仓/成交证据时，绝不宣布完成——这是对旧 bug 的安全兜底。"""
    result = reconcile_batch_with_mt5(
        db=None, repo=None, batch_id="b-x", terminal_id="T",
        ticket_rows=pending(11), mt5_ctx=None)
    assert result["ok"] is False
    assert result["reason"] == "NO_MT5_CONTEXT"


def test_deal_volume_units_derived_from_step():
    """只给 volume 时按 volume_step 换算整数单位，否则 F4 filled 恒为 0 → 永远 UNKNOWN。"""
    from app.f3_executor_daemon import deal_units_from_volume
    assert deal_units_from_volume(0.10, 0.01) == 10
    assert deal_units_from_volume(0.05, 0.01) == 5
    assert deal_units_from_volume(0.0, 0.01) == 0
    assert deal_units_from_volume(0, 0) == 0
    # EA NDJSON 已提供单位时以其为准
    assert deal_units_from_volume(0.10, 0.01, provided=7) == 7
    # 浮点误差：3 步 = 0.03
    assert deal_units_from_volume(0.03, 0.01) == 3


# ==================== R6: 租约精确释放 ====================

def _f1_env():
    from f1_db import Database, Repo, LS_EXECUTE_GRANTED, LS_SUBMITTED, LS_RELEASED
    db = Database(":memory:")
    repo = Repo(db)
    return db, repo, LS_EXECUTE_GRANTED, LS_SUBMITTED, LS_RELEASED


def test_release_reconciled_requires_exact_match():
    from f1_db import StaleLeaseRejected
    db, repo, LS_EG, LS_SUB, LS_REL = _f1_env()
    with db.tx() as cur:
        cur.execute(
            "INSERT INTO position_close_leases"
            "(terminal_id,position_ticket,position_identifier,batch_id,owner_channel,"
            " owner_instance_id,owner_epoch,lease_version,owner_state,acquired_at_ms) "
            "VALUES(?,?,?,?,?,?,?,?,?,?)",
            ("T", 11, 1001, "B1", "EA_BATCH", "actor", 0, 3, LS_SUB, 1000))

    # 全匹配 → 释放
    repo.release_reconciled("T", 11, "B1", 3, identifier=1001)
    row = db.query_one("SELECT owner_state FROM position_close_leases "
                       "WHERE terminal_id='T' AND position_ticket=11")
    assert row["owner_state"] == LS_REL

    # 版本错 → 拒绝
    with pytest.raises(StaleLeaseRejected):
        repo.release_reconciled("T", 12, "BX", 3, identifier=1001)


def test_release_reconciled_rejects_wrong_version_identifier():
    from f1_db import StaleLeaseRejected
    db, repo, LS_EG, LS_SUB, LS_REL = _f1_env()
    with db.tx() as cur:
        cur.execute(
            "INSERT INTO position_close_leases"
            "(terminal_id,position_ticket,position_identifier,batch_id,owner_channel,"
            " owner_instance_id,owner_epoch,lease_version,owner_state,acquired_at_ms) "
            "VALUES(?,?,?,?,?,?,?,?,?,?)",
            ("T", 21, 2001, "B2", "EA_BATCH", "actor", 0, 5, LS_SUB, 1000))
    with pytest.raises(StaleLeaseRejected):
        repo.release_reconciled("T", 21, "B2", 4, identifier=2001)  # 版本错
    with pytest.raises(StaleLeaseRejected):
        repo.release_reconciled("T", 21, "B2", 5, identifier=9999)  # identifier 错
    row = db.query_one("SELECT owner_state FROM position_close_leases "
                       "WHERE terminal_id='T' AND position_ticket=21")
    assert row["owner_state"] == LS_SUB  # 都没被释放


def test_persist_submit_evidence_idempotent():
    """提交证据重复落库不产生重复映射（幂等）。"""
    from app.database.db import Database as ProdDB
    import tempfile
    fd, path = tempfile.mkstemp(suffix=".db")
    os.close(fd)
    try:
        db = ProdDB(path)
        from f1_db import Repo
        repo = Repo(db)
        a = ack([item(11, req=99111, cid="cid-11-00000001")])
        n1 = persist_submit_evidence(repo, "B1", "T", a)
        n2 = persist_submit_evidence(repo, "B1", "T", a)
        assert n1 == 1 and n2 == 1
        rows = db.query("SELECT * FROM intent_terminal_result_map "
                        "WHERE terminal_id='T' AND client_intent_id='cid-11-00000001'")
        assert len(rows) == 1
        db.close()
    finally:
        for suf in ("", "-wal", "-shm"):
            try:
                os.remove(path + suf)
            except OSError:
                pass


# ==================== PR-1A: NDJSON 证据解析与归因 ====================

def _ndjson_line(batch="B1", intent="cid-11-00000001", ticket=11, ident=1001,
                 deal=555001, order=777, entry=1, volume=0.01, schema=1):
    import json
    return json.dumps({
        "schema": schema, "batch": batch, "intent": intent, "ticket": ticket,
        "identifier": ident, "posid": ident, "deal": deal, "order": order,
        "time_msc": 1700000000000, "entry": entry, "type": 1, "volume": volume,
    }, ensure_ascii=False)


def test_ndjson_load_parses_and_checks_fields(tmp_path):
    """NDJSON 解析：合法行入库、坏 json/schema 不符/字段不符进 rejected，不猜测。"""
    from f4_reconcile import load_deal_evidence
    p = tmp_path / "xcat_f3_deal_evidence.ndjson"
    good = _ndjson_line()
    bad_schema = _ndjson_line(schema=99)
    bad_ident = _ndjson_line(deal=555002, ident=1001)
    bad_ident_obj = bad_schema
    lines = [good,
             "{bad json",
             bad_schema,
             _ndjson_line(deal=555003, intent=""),  # 空 intent
             '{"schema":1,"batch":"B1","intent":"x","ticket":11}',  # 缺字段
             _ndjson_line(batch="B-OTHER", deal=555004),  # 其他批次
             ]
    p.write_text("\n".join(lines) + "\n", encoding="utf-8")
    recs, off, rejected = load_deal_evidence("B1", str(p))
    assert len(recs) == 1 and recs[0].deal == 555001
    assert recs[0].intent == "cid-11-00000001"
    assert off > 0
    # 其他批次行被跳过（既不入库也不算 rejected）
    assert all("B-OTHER" not in str(r) for r in rejected)
    # 坏 json / schema / 空 intent / 缺字段 → rejected
    reasons = " ".join(str(r.get("reason", "")) for r in rejected)
    assert "bad json" in reasons and "schema mismatch" in reasons
    assert "invalid" in reasons


def test_ndjson_load_offset_resume_no_duplicate(tmp_path):
    """断点续传：第二次从 offset 读不到重复证据（去重由 offset + DB 兜底）。"""
    from f4_reconcile import load_deal_evidence
    p = tmp_path / "ev.ndjson"
    p.write_text(_ndjson_line(deal=1) + "\n", encoding="utf-8")
    recs1, off, _ = load_deal_evidence("B1", str(p))
    assert len(recs1) == 1
    recs2, off2, _ = load_deal_evidence("B1", str(p), offset=off)
    assert recs2 == [] and off2 == off  # 无新增 → 不重复归因
    # 追加一行后只读到新行
    with open(p, "a", encoding="utf-8") as fh:
        fh.write(_ndjson_line(deal=2) + "\n")
    recs3, _, _ = load_deal_evidence("B1", str(p), offset=off)
    assert len(recs3) == 1 and recs3[0].deal == 2


def test_ndjson_record_deal_without_request_id_mapping():
    """核心回归：NDJSON intent 直归因，无 request_id 映射也能入账（异步 deal 常态）。"""
    from f1_db import Database, Repo, IS_SUBMITTED, IS_COMMITTED, LS_EXECUTE_GRANTED
    from f4_reconcile import Reconciler, DealEvidence, ATTR_EA_NDJSON
    db = Database(":memory:")
    repo = Repo(db)
    now = int(__import__("time").time() * 1000)
    cid = "cid-11-00000001"
    with db.tx() as cur:
        cur.execute(
            "INSERT INTO batch_close_orders(batch_id,source_id,master_login,"
            "source_epoch,trigger_event_key,batch_state,created_at_ms) "
            "VALUES('B1','src',0,'epoch','evt-1','PREPARING',?)", (now,))
        cur.execute(
            "INSERT INTO batch_close_tickets(batch_id,terminal_id,position_ticket,"
            "position_identifier,mapping_id,target_volume,target_volume_units,volume_step,lease_version,"
            "owner_state,baseline_deal_ticket,grant_state,submit_state) "
            "VALUES('B1','T',11,1001,0,0.01,1,0.01,1,?,NULL,'NONE','NONE')",
            (LS_EXECUTE_GRANTED,))
        cur.execute(
            "INSERT INTO batch_close_submit_intents(batch_id,terminal_id,position_ticket,"
            "client_intent_id,grant_seq,lease_version,emergency_epoch,intent_state,"
            "call_attempted,created_at_ms) VALUES('B1','T',11,?,1,1,0,?,1,?)",
            (cid, IS_SUBMITTED, now))
    # 故意不写 intent_terminal_result_map —— request_id 映射缺失
    rec = Reconciler(db, repo)
    ev = DealEvidence(
        deal_ticket=555001, deal_time_msc=now, deal_entry=1, deal_type=1,
        deal_volume=0.01, deal_volume_units=1, deal_position_id=1001,
        terminal_request_id=0, order_ticket=777,
        attribution_source=ATTR_EA_NDJSON)
    result = rec.record_deal("B1", "T", 11, ev, client_intent_id=cid,
                             attribution_source=ATTR_EA_NDJSON)
    assert result in ("INSERTED", "UPDATED")
    assert rec._batch_deal_units("B1", "T", 11)[0] == 1


def test_ndjson_record_deal_wrong_intent_rejected():
    """NDJSON intent 与本批不符 → 拒绝归因，绝不串批。"""
    from f1_db import Database, Repo, IS_SUBMITTED, LS_EXECUTE_GRANTED
    from f4_reconcile import Reconciler, DealEvidence, ATTR_EA_NDJSON, NoEvidenceError
    db = Database(":memory:")
    repo = Repo(db)
    now = int(__import__("time").time() * 1000)
    with db.tx() as cur:
        cur.execute(
            "INSERT INTO batch_close_orders(batch_id,source_id,master_login,"
            "source_epoch,trigger_event_key,batch_state,created_at_ms) "
            "VALUES('B1','src',0,'epoch','evt-1','PREPARING',?)", (now,))
        cur.execute(
            "INSERT INTO batch_close_tickets(batch_id,terminal_id,position_ticket,"
            "position_identifier,mapping_id,target_volume,target_volume_units,volume_step,lease_version,"
            "owner_state,baseline_deal_ticket,grant_state,submit_state) "
            "VALUES('B1','T',11,1001,0,0.01,1,0.01,1,?,NULL,'NONE','NONE')",
            (LS_EXECUTE_GRANTED,))
        cur.execute(
            "INSERT INTO batch_close_submit_intents(batch_id,terminal_id,position_ticket,"
            "client_intent_id,grant_seq,lease_version,emergency_epoch,intent_state,"
            "call_attempted,created_at_ms) VALUES('B1','T',11,'cid-correct-000001',1,1,0,?,1,?)",
            (IS_SUBMITTED, now))
    rec = Reconciler(db, repo)
    ev = DealEvidence(
        deal_ticket=555001, deal_time_msc=now, deal_entry=1, deal_type=1,
        deal_volume=0.01, deal_volume_units=1, deal_position_id=1001,
        terminal_request_id=0, attribution_source=ATTR_EA_NDJSON)
    with pytest.raises(NoEvidenceError, match="client_intent_id"):
        rec.record_deal("B1", "T", 11, ev, client_intent_id="cid-wrong-00000001",
                        attribution_source=ATTR_EA_NDJSON)


def test_dup_deal_ticket_only_counted_once():
    """同一 deal_ticket 重复上报，DB UNIQUE 兜底只累计一次成交量。"""
    from f1_db import Database, Repo, IS_SUBMITTED, LS_EXECUTE_GRANTED, IS_CALL_AUTHORIZED
    from f4_reconcile import Reconciler, DealEvidence, ATTR_EA_NDJSON
    db = Database(":memory:")
    repo = Repo(db)
    now = int(__import__("time").time() * 1000)
    cid = "cid-11-00000001"
    with db.tx() as cur:
        cur.execute(
            "INSERT INTO batch_close_orders(batch_id,source_id,master_login,"
            "source_epoch,trigger_event_key,batch_state,created_at_ms) "
            "VALUES('B1','src',0,'epoch','evt-1','PREPARING',?)", (now,))
        cur.execute(
            "INSERT INTO batch_close_tickets(batch_id,terminal_id,position_ticket,"
            "position_identifier,mapping_id,target_volume,target_volume_units,volume_step,lease_version,"
            "owner_state,baseline_deal_ticket,grant_state,submit_state) "
            "VALUES('B1','T',11,1001,0,0.01,1,0.01,1,?,NULL,'NONE','NONE')",
            (LS_EXECUTE_GRANTED,))
        cur.execute(
            "INSERT INTO batch_close_submit_intents(batch_id,terminal_id,position_ticket,"
            "client_intent_id,grant_seq,lease_version,emergency_epoch,intent_state,"
            "call_attempted,created_at_ms) VALUES('B1','T',11,?,1,1,0,?,1,?)",
            (cid, IS_SUBMITTED, now))
    rec = Reconciler(db, repo)
    ev = DealEvidence(
        deal_ticket=555001, deal_time_msc=now, deal_entry=1, deal_type=1,
        deal_volume=0.01, deal_volume_units=1, deal_position_id=1001,
        terminal_request_id=0, attribution_source=ATTR_EA_NDJSON)
    rec.record_deal("B1", "T", 11, ev, client_intent_id=cid,
                    attribution_source=ATTR_EA_NDJSON)
    rec.record_deal("B1", "T", 11, ev, client_intent_id=cid,
                    attribution_source=ATTR_EA_NDJSON)
    assert rec._batch_deal_units("B1", "T", 11)[0] == 1  # 不是 2


# ==================== PR-1B: SUBMITTING 阶段判断 ====================

def _submitting_env():
    from app.database.db import Database as ProdDB
    import tempfile
    fd, path = tempfile.mkstemp(suffix=".db")
    os.close(fd)
    return ProdDB(path), path


def test_submit_never_authorized_vs_authorized(tmp_path):
    """SUBMITTING 分阶段：无授权证据 → 可回退；有 result map → 只读对账。"""
    from app.f3_executor_daemon import _submit_ever_authorized
    from f1_db import Repo, IS_COMMITTED, IS_SUBMITTED
    db, path = _submitting_env()
    try:
        repo = Repo(db)
        now = int(__import__("time").time() * 1000)
        tickets = [{"position_ticket": 11}]
        # 未授权：intent 仅 COMMITTED，call_attempted=0，无 result map
        with db.tx() as cur:
            cur.execute(
                "INSERT INTO batch_close_submit_intents(batch_id,terminal_id,position_ticket,"
                "client_intent_id,grant_seq,lease_version,emergency_epoch,intent_state,"
                "call_attempted,created_at_ms) VALUES('B1','T',11,'cid-never-0000001',1,1,0,?,0,?)",
                (IS_COMMITTED, now))
        ever, stages = _submit_ever_authorized(db, "B1", "T", tickets)
        assert ever is False and "COMMITTED" in stages
        # 加 result map → 变为已授权
        with db.tx() as cur:
            cur.execute(
                "INSERT INTO intent_terminal_result_map(terminal_id,client_intent_id,"
                "terminal_request_id,order_ticket,created_at_ms) "
                "VALUES('T','cid-never-0000001',99100,777,?)", (now,))
        ever2, stages2 = _submit_ever_authorized(db, "B1", "T", tickets)
        assert ever2 is True and "HAS_RESULT" in stages2
    finally:
        db.close()
        for suf in ("", "-wal", "-shm"):
            try:
                os.remove(path + suf)
            except OSError:
                pass


# ==================== 1.8A: CMD_BATCH_COMPLETE 协议 ====================

def test_cmd_batch_complete_constant_and_wal_state():
    """1.8A 协议常量在 Python/EA 两侧对齐（CMD=9, WAL_ST_COMPLETED=6）。"""
    from xc_batch_shm import CMD_BATCH_COMPLETE
    assert CMD_BATCH_COMPLETE == 9
    mq5 = open(os.path.join(ROOT, "f1_batch_close", "XCAT_F3_LinkExecutor.mq5"),
               encoding="utf-8", errors="replace").read()
    assert "#define CMD_BATCH_COMPLETE      9" in mq5
    assert "#define WAL_ST_COMPLETED   6" in mq5
    # 完成命令分支必须在 FrozenGateReject 调用之前（否则 FROZEN 下无法收口）
    idx_cmd = mq5.index("if(h.command_type == CMD_BATCH_COMPLETE)")
    idx_gate = mq5.index("if(FrozenGateReject(h, count)) return;")
    assert idx_cmd < idx_gate


def test_f3_link_complete_wal_sends_correct_command():
    """complete_wal() 发 CMD_BATCH_COMPLETE(9) 并接受 ACK_RECEIVED。"""
    from f3_link import BatchLinkController, CMD_BATCH_COMPLETE, ACK_RECEIVED
    # 用最小假 controller 验证方法体（不依赖真实共享内存）
    ctl = object.__new__(BatchLinkController)
    sent = {}

    class FakeCW:
        def write(self, **kw):
            sent.update(kw)

    ctl._cw = FakeCW()
    ctl.batch_id = "B1"
    ctl.clock = lambda: 1000
    ctl._wait_ack = lambda types, timeout_s: {"ack_type": ACK_RECEIVED}
    res = ctl.complete_wal()
    assert res["ok"] is True
    assert sent["command_type"] == CMD_BATCH_COMPLETE == 9
    assert sent["batch_id"] == "B1"
    assert sent["tickets"] == []


# ==================== PR-1B: 冲突证据隔离 ====================

def test_conflicting_request_id_marks_intent_conflict(tmp_path):
    """同一 intent 冲突 request_id → 标 CONFLICT + 写审计，不覆盖原始映射。"""
    from app.database.db import Database as ProdDB
    from f1_db import Repo, CallAttemptRejected, IS_CONFLICT, IS_SUBMITTED
    db = ProdDB(str(tmp_path / "c.db"))
    repo = Repo(db)
    now = int(__import__("time").time() * 1000)
    cid = "cid-11-00000001"
    with db.tx() as cur:
        cur.execute(
            "INSERT INTO batch_close_submit_intents(batch_id,terminal_id,position_ticket,"
            "client_intent_id,grant_seq,lease_version,emergency_epoch,intent_state,"
            "call_attempted,created_at_ms) VALUES('B1','T',11,?,1,1,0,?,1,?)",
            (cid, IS_SUBMITTED, now))
    repo.record_terminal_result(cid, 99100, 777, 10009, terminal_id="T", batch_id="B1")
    with pytest.raises(CallAttemptRejected, match="conflict"):
        repo.record_terminal_result(cid, 99199, 888, 10009, terminal_id="T", batch_id="B1")
    row = db.query_one("SELECT intent_state FROM batch_close_submit_intents "
                       "WHERE client_intent_id=?", (cid,))
    assert row["intent_state"] == IS_CONFLICT
    # 原始映射未被覆盖
    m = db.query_one("SELECT terminal_request_id FROM intent_terminal_result_map "
                     "WHERE client_intent_id=?", (cid,))
    assert int(m["terminal_request_id"]) == 99100
    db.close()
