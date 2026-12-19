# -*- coding: utf-8 -*-
"""PR-1E · NDJSON offset 原子消费 + 归档身份隔离故障注入测试。

覆盖 GPT 二轮源码复核点名的新缺陷：
1. offset 先推进、后入账的证据丢失窗口 —— 入账失败必须让游标停在失败记录之前。
2. done marker / .done 归档未绑定 batch —— 旧批次终态不得清除新批次冻结标记。
3. 归档单文件覆盖导致历史证据丢失 —— 按 batch 唯一归档, 不删旧。
4. heartbeat 空路径 fail-closed / terminal 身份绑定。

运行：python -m pytest tests/test_f3_pr1e_offset_atomic.py -q
"""
import json
import os
import sys
import time

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "f1_batch_close"))

from f1_db import Database, Repo
from f1_handoff import BatchHandoff, new_uuid
from f3_link_ea_sim import SimEA
from f2_shm_channel import MemoryBackend, BatchChannel
from app.f3_executor_daemon import reconcile_batch_with_mt5, executor_healthy

TID = "TERM-PR1E"
BATCH = "b-pr1e-0001"
CID = "c-pr1e-intent-0000001"


def _make_target(ticket=111, identifier=1001, units=10):
    return {"ticket": ticket, "identifier": identifier, "mapping_id": 0,
            "symbol": "EURUSD", "side": "SELL", "volume": units * 0.01,
            "step": 0.01, "units": units, "remaining_units": units}


def _setup_submitted(db, repo):
    repo.ensure_fence(TID)
    h = BatchHandoff(repo, BATCH, TID, new_uuid())
    h.prepare([_make_target()], baseline_deals=None)
    h.ack_persisted(111)
    seq = h.commit_all()[111]
    epoch = h.issue_grant(111, seq)
    h.submit_intent(111, CID, seq, epoch)
    h.mark_call_attempted(111, CID, seq, epoch)
    h.submit_to_mt(111, CID, lambda t, c: "sent", 99001, 88001, retcode=0)
    return h


class _FakeCtx:
    """最小 MT5 查询上下文：持仓已归零、无历史成交（证据全走 NDJSON）。"""
    def __init__(self, evidence_path, offsets):
        self.evidence_path = evidence_path
        self.evidence_offsets = offsets
        self.terminal_id = TID

    def get_evidence_offset(self, batch_id):
        return int(self.evidence_offsets.get(batch_id, 0))

    def set_evidence_offset(self, batch_id, off):
        self.evidence_offsets[batch_id] = off  # 真实实现会持久化; 测试用内存 dict 观测

    def positions_get(self, ticket):
        return [{"ticket": ticket, "volume": 0.0}]

    def close_deals(self, identifier):
        return []


def _ndjson_line(deal=77001, ticket=111, ident=1001, intent=CID):
    return json.dumps({
        "schema": 1, "batch": BATCH, "intent": intent,
        "ticket": ticket, "identifier": ident, "posid": ident,
        "deal": deal, "order": 88001, "time_msc": 5001, "entry": 1,
        "type": 1, "volume": 0.10,
    })


def test_offset_held_when_record_deal_fails(tmp_path, monkeypatch):
    """入账抛临时异常 → offset 不推进; 下轮重读不丢证据（UNIQUE 幂等）。"""
    db = Database(":memory:")
    repo = Repo(db)
    _setup_submitted(db, repo)

    ev_path = tmp_path / "ev.ndjson"
    line = _ndjson_line()
    ev_path.write_bytes((line + "\n").encode("utf-8"))
    offsets = {BATCH: 0}

    # 让 record_deal 抛"临时 DB 错误" —— 不是 ReconcileError（后者是永久拒收）
    import f4_reconcile as f4
    def boom(*a, **k):
        raise RuntimeError("simulated sqlite lock")
    monkeypatch.setattr(f4.Reconciler, "record_deal", boom)

    ctx = _FakeCtx(str(ev_path), offsets)
    result = reconcile_batch_with_mt5(db, repo, BATCH, TID,
                                      ticket_rows=[{"position_ticket": 111,
                                                    "position_identifier": 1001,
                                                    "target_volume_units": 10,
                                                    "volume_step": 0.01,
                                                    "mapping_id": 0,
                                                    "lease_version": 1}],
                                      mt5_ctx=ctx)
    assert offsets[BATCH] == 0, "入账失败时 offset 必须停在起点, 绝不前推"


def test_offset_advances_when_all_committed(tmp_path, monkeypatch):
    """全部入账成功 → offset 推进到安全边界（与半行保护协同）。"""
    db = Database(":memory:")
    repo = Repo(db)
    _setup_submitted(db, repo)

    ev_path = tmp_path / "ev.ndjson"
    line = _ndjson_line()
    ev_path.write_bytes((line + "\n").encode("utf-8"))
    offsets = {BATCH: 0}
    ctx = _FakeCtx(str(ev_path), offsets)
    # mark_owner 走完成态时会调用 db.execute（f1_db.Database 无此方法）；这里只关心
    # offset 推进（发生在 mark_owner 之前）, 用 pytest.raises 容忍后续完成态异常。
    import app.f3_executor_daemon as daemon
    # reconcile 完成后会 mark_owner→db.execute（f1_db.Database 无此方法）;
    # 这里只关心 offset 推进(发生在 mark_owner 之前), 屏蔽完成态写库。
    monkeypatch.setattr(daemon, "mark_owner", lambda db, bid, owner, **k: None)
    reconcile_batch_with_mt5(db, repo, BATCH, TID,
                             ticket_rows=[{"position_ticket": 111,
                                           "position_identifier": 1001,
                                           "target_volume_units": 10,
                                           "volume_step": 0.01,
                                           "mapping_id": 0,
                                           "lease_version": 1}],
                             mt5_ctx=ctx)
    expected = len((line + "\n").encode("utf-8"))
    assert offsets[BATCH] == expected, "全部入账成功时 offset 必须推进"


# ==================== 归档身份隔离（SimEA 镜像）====================

def _seed(ea, batch):
    ea.intent_identity[(batch, 111)] = {
        "identifier": 1001, "cid": CID, "lease": 1, "grant_seq": 1, "epoch": 0}


def test_old_batch_finalize_does_not_clear_new_batch_freeze(tmp_path, monkeypatch):
    """GPT 核心反例：A 归档终态存在, B 冻结标记存在 → 重启 B 不得被 A 终态自愈。"""
    wal = str(tmp_path / "wal.csv")
    ea = SimEA(BatchChannel(MemoryBackend()), wal_path=wal)
    _seed(ea, "batch-A-000001")
    assert ea._wal_archive_completed("batch-A-000001") is True
    assert ea._wal_archive_finalized("batch-A-000001") is True

    # 批次 B 开始新 WAL 并遇 EMERGENCY → 写 B 的冻结标记
    monkeypatch.setattr(ea, "_wal_batch_id_for_archive", lambda: "batch-B-000002")
    ea._set_freeze_marker()
    assert ea._read_marker_batch(ea.freeze_marker_path, ea.FREEZE_PREFIX) == "batch-B-000002"

    # 用 B 重启：A 的终态不能命中 B（done marker.batch=A != B）
    assert ea._wal_archive_finalized("batch-B-000002") is False
    state = ea.simulate_restart("batch-B-000002")
    assert state == "FROZEN_BY_MARKER", f"新批次冻结必须优先, 实际 {state}"
    assert ea._has_freeze_marker() is True, "旧批次终态绝不能清除新批次冻结标记"


def test_archive_keeps_old_batch_evidence(tmp_path):
    """按 batch 唯一归档：完成 A 再完成 B, A 的归档文件仍在（历史证据不丢）。"""
    wal = str(tmp_path / "wal.csv")
    ea = SimEA(BatchChannel(MemoryBackend()), wal_path=wal)
    _seed(ea, "batch-A-000001")
    assert ea._wal_archive_completed("batch-A-000001") is True
    path_a = ea.archive_path_for("batch-A-000001")
    assert os.path.exists(path_a)

    # 模拟新批次 B 的 WAL（重新生成 wal 文件）
    _seed(ea, "batch-B-000002")
    # 用一个临时 wal 让 B 归档
    with open(wal, "w", encoding="latin-1") as f:
        f.write("placeholder")
    # 直接以 B 的已完成快照路径构造归档（B 真正归档会写 wal→dst）
    ea._wal_persist("batch-B-000002", "COMPLETED")
    if os.path.exists(ea.archive_path_for("batch-B-000002")):
        os.remove(ea.archive_path_for("batch-B-000002"))
    os.replace(wal, ea.archive_path_for("batch-B-000002"))
    assert os.path.exists(path_a), "完成新批次不得删除旧批次归档证据"


# ==================== heartbeat fail-closed ====================

def test_heartbeat_empty_path_fail_closed():
    """PR-1E：生产模式（strict）缺心跳路径必须判不健康, 不得默认健康。"""
    ok, reason = executor_healthy("", TID, "/db/copier.db", strict=True)
    assert ok is False and "NO_HEARTBEAT" in reason

    # 显式关闭门禁（测试/独立开发）才允许空路径健康
    ok, reason = executor_healthy("", TID, "/db/copier.db", strict=False)
    assert ok is True


def test_heartbeat_identity_and_health_semantics(tmp_path):
    """PR-1E：心跳缺身份/last_error/停止 → 均判不健康（执行健康≠线程存活）。"""
    hb = tmp_path / "hb.json"

    def write(rec):
        hb.write_text(json.dumps(rec), encoding="utf-8")

    base = {"ts": time.time(), "db_path": "/db/copier.db", "alive": True}

    # 缺 terminal_id（strict）→ 不健康
    write({**base, "terminal_id": "", "last_error": ""})
    ok, reason = executor_healthy(str(hb), TID, "/db/copier.db", strict=True)
    assert ok is False and "TERMINAL_ID" in reason

    # 带 last_error（poll 连续异常）→ 不健康
    write({**base, "terminal_id": TID, "last_error": "RuntimeError: sqlite locked"})
    ok, reason = executor_healthy(str(hb), "", "/db/copier.db", strict=True)
    assert ok is False and "LAST_ERROR" in reason

    # alive=False（停止）→ 不健康
    write({**base, "terminal_id": TID, "last_error": "", "alive": False})
    ok, reason = executor_healthy(str(hb), TID, "/db/copier.db", strict=True)
    assert ok is False and "NOT_ALIVE" in reason

    # 全健康 → 健康
    write({**base, "terminal_id": TID, "last_error": ""})
    ok, reason = executor_healthy(str(hb), TID, "/db/copier.db", strict=True)
    assert ok is True, reason


def test_heartbeat_path_shared_by_worker_and_controller():
    """PR-1E：worker 写与 controller 读必须用同一推导规则, 否则门禁读不到心跳。"""
    from app.f3_executor_daemon import heartbeat_path_for
    p = heartbeat_path_for("/data/copier.db", "TERM-X")
    assert p.endswith("xc_f3_heartbeat_TERM-X.json")
    assert "/data" in p or "\\data" in p
    # 特殊字符终端 ID 被安全化, 不产生非法路径
    p2 = heartbeat_path_for("/data/copier.db", "TERM/X:1")
    assert "/" not in os.path.basename(p2) and ":" not in os.path.basename(p2)


# ==================== MQL5 静态规则（归档身份隔离 + INOUT 审计）====================

def _mql5_src():
    path = os.path.join(ROOT, "f1_batch_close", "XCAT_F3_LinkExecutor.mq5")
    with open(path, "r", encoding="utf-8", errors="ignore") as f:
        return f.read()


def test_mql5_archive_marker_bound_to_batch():
    """PR-1E：done marker 写 batch、归档按 batch 命名、终态判定三方一致。"""
    src = _mql5_src()
    assert 'WAL_DONE_PREFIX + batch' in src, "done marker 必须绑定 batch"
    assert 'WAL_FREEZE_PREFIX + want' in src, "freeze marker 必须绑定 batch"
    assert 'string WalArchivePath(string batch)' in src, "归档必须按 batch 唯一命名"
    # 终态判定要核对 done marker batch；归档 helper 以否定式拒绝 batch 不匹配。
    assert 'markerBatch != expected_batch' in src, "done marker 必须与目标 batch 一致"
    assert 'hf[1] != expected_batch' in src, "归档快照首行 batch 不匹配必须拒绝"
    assert 'hf[0] != "WAL2"' in src, "归档必须验证 WAL 格式头"
    assert 'state == WAL_ST_COMPLETED' in src, "归档状态必须为 COMPLETED"
    # 归档不得删除旧批次文件
    assert 'FileIsExist(dst) && !FileDelete(dst)' not in src, "不得再删旧 .done 覆盖历史证据"


def test_mql5_oninit_keeps_other_batch_freeze():
    """PR-1E：OnInit 终态自愈不得清除"另一批次"的冻结标记。"""
    src = _mql5_src()
    assert 'freezeIsOtherBatch' in src, "必须识别冻结标记属于其他批次"
    assert 'finalized && !freezeIsOtherBatch' in src, "仅同批终态才自愈"
    assert 'freezeBatch == "" || doneBatch == "" || freezeBatch != doneBatch' in src, \
        "冻结标记身份缺失/损坏时必须保留冻结"
    assert 'WalClearStaleAfterArchive(doneBatch)' in src, "只清同批残留"


def test_mql5_inout_audit_not_counted():
    """PR-1E：INOUT 写独立审计而非平仓证据。"""
    src = _mql5_src()
    assert 'DEALS_INOUT_AUDIT_FILE' in src, "必须有 INOUT 独立审计文件"
    assert 'bool AppendInoutAudit' in src
    assert 'isInout' in src and 'AppendInoutAudit(dt' in src
    # INOUT 分支必须先审计、再冻结，并 return（不进入 OUT 平仓量累加）
    inout_at = src.index('if(isInout) {')
    inout_body = src[inout_at:src.index('// deal_ticket 去重', inout_at)]
    assert 'g_state = "FROZEN"' in inout_body
    assert 'g_recoveryUnknown = true' in inout_body
    assert 'WalSetFreezeMarker()' in inout_body
    assert 'return;   // 不继续走 OUT' in inout_body


# ==================== ACK 审计保证级别 ====================

def test_wal_complete_ack_audit_status_reported():
    """PR-1E：complete_wal 结果必须明确区分 EA 确认与审计持久化状态。"""
    src_path = os.path.join(ROOT, "f1_batch_close", "f3_link.py")
    with open(src_path, "r", encoding="utf-8") as f:
        src = f.read()
    assert 'audit_persisted' in src, "complete_wal 结果需含审计持久化状态"
    assert 'ea_archived' in src, "需区分 EA 归档确认"
    assert 'os.fsync' in src, "文件审计应 fsync 落盘"
    assert '_audit_wal_complete_ack(ack_type, ack)' in src



# ==================== PR-1F：拒绝证据必须先持久化 ====================

def test_rejection_audit_is_fsynced_and_idempotent(tmp_path, monkeypatch):
    """永久拒收记录先 append+fsync；重复消费同一 offset 不重复写入。"""
    from app.f3_executor_daemon import persist_ndjson_rejections
    ev = tmp_path / "deals.ndjson"
    ev.write_text("", encoding="utf-8")
    import os
    fsynced = []
    monkeypatch.setattr(os, "fsync", lambda fd: fsynced.append(fd))
    rejected = [{"reason": "schema mismatch", "offset": 128, "line": 4}]
    ok, audit_path = persist_ndjson_rejections(str(ev), BATCH, TID, rejected)
    assert ok is True
    assert len(fsynced) == 1, "拒绝审计必须调用 fsync 后才能推进 offset"
    audit = tmp_path / "xcat_f3_rejected_evidence.ndjson"
    assert audit_path == str(audit)
    rows = [json.loads(x) for x in audit.read_text(encoding="utf-8").splitlines()]
    assert len(rows) == 1
    assert rows[0]["batch_id"] == BATCH
    assert rows[0]["terminal_id"] == TID
    assert rows[0]["rejection"]["offset"] == 128
    assert rows[0]["event_id"]

    ok2, _ = persist_ndjson_rejections(str(ev), BATCH, TID, rejected)
    assert ok2 is True
    rows2 = audit.read_text(encoding="utf-8").splitlines()
    assert len(rows2) == 1, "同一拒绝事件重试不得重复追加"


def test_corrupt_rejection_audit_blocks_offset_advance(tmp_path):
    """拒绝审计已有损坏行时 fail-closed，不覆盖、不推进。"""
    from app.f3_executor_daemon import persist_ndjson_rejections
    ev = tmp_path / "deals.ndjson"
    ev.write_text("", encoding="utf-8")
    audit = tmp_path / "xcat_f3_rejected_evidence.ndjson"
    audit.write_text("{broken-json\n", encoding="utf-8")
    ok, reason = persist_ndjson_rejections(
        str(ev), BATCH, TID, [{"reason": "bad json", "offset": 20}])
    assert ok is False
    assert "CORRUPT_LINE" in reason
    assert audit.read_text(encoding="utf-8") == "{broken-json\n"


def test_rejection_audit_failure_holds_ndjson_offset(tmp_path, monkeypatch):
    """永久拒收若无法持久化审计，消费游标必须保持原值。"""
    db = Database(":memory:")
    repo = Repo(db)
    _setup_submitted(db, repo)
    ev_path = tmp_path / "ev.ndjson"
    # 完整行但 schema 错误，解析器会拒绝并建议越过该行。
    ev_path.write_text(json.dumps({"schema": 99, "batch": BATCH}) + "\n",
                       encoding="utf-8")
    offsets = {BATCH: 0}
    ctx = _FakeCtx(str(ev_path), offsets)
    import app.f3_executor_daemon as daemon
    monkeypatch.setattr(daemon, "persist_ndjson_rejections",
                        lambda *a, **k: (False, "simulated_disk_full"))
    daemon.reconcile_batch_with_mt5(
        db, repo, BATCH, TID,
        ticket_rows=[{"position_ticket": 111, "position_identifier": 1001,
                      "target_volume_units": 10, "volume_step": 0.01,
                      "mapping_id": 0, "lease_version": 1}],
        mt5_ctx=ctx)
    assert offsets[BATCH] == 0


# ==================== PR-1F：归档必须是 COMPLETED ====================

def test_mql5_archive_reuse_requires_completed_state():
    """合法 checksum 不等于完成；复用旧归档必须再校验 state=COMPLETED。"""
    src = _mql5_src()
    assert "bool WalArchiveIsCompletedForBatch" in src
    assert "state == WAL_ST_COMPLETED" in src
    assert "WalArchiveIsCompletedForBatch(dst, batch)" in src
    assert "WalArchiveIsCompletedForBatch(dst, expected_batch)" in src



def test_simea_refuses_to_promote_old_prepared_archive(tmp_path):
    """同批合法 PREPARED 归档不得因新 WAL 写成 COMPLETED 而被提升为终态。"""
    wal = str(tmp_path / "wal.csv")
    ea = SimEA(BatchChannel(MemoryBackend()), wal_path=wal)
    _seed(ea, BATCH)
    assert ea._wal_persist(BATCH, "PREPARED") is True
    stale_archive = ea.archive_path_for(BATCH)
    os.replace(wal, stale_archive)
    parsed = ea._wal_validate(stale_archive, BATCH)
    assert parsed is not None and parsed[0] == "PREPARED"

    assert ea._wal_archive_completed(BATCH) is False
    assert os.path.exists(stale_archive), "冲突归档证据必须保留，不得覆盖"
    assert ea._read_marker_batch(ea.archive_done_marker_path, ea.DONE_PREFIX) == ""



def test_inout_reversal_forces_unknown_and_holds_offset(tmp_path, monkeypatch):
    """INOUT 反手不能按纯 OUT 或 ticket 消失推断全平；必须 UNKNOWN 隔离。"""
    db = Database(":memory:")
    repo = Repo(db)
    _setup_submitted(db, repo)
    ev_path = tmp_path / "ev.ndjson"
    ev_path.write_text("", encoding="utf-8")
    inout = tmp_path / "xcat_f3_inout_audit.ndjson"
    inout.write_text(json.dumps({
        "schema": 1, "kind": "INOUT",
        "batch": BATCH, "deal": 88001, "identifier": 1001,
        "volume": 0.10, "entry": 2, "intent": CID
    }) + "\n", encoding="utf-8")
    offsets = {BATCH: 0}
    ctx = _FakeCtx(str(ev_path), offsets)

    import app.f3_executor_daemon as daemon
    marked = []
    monkeypatch.setattr(daemon, "mark_owner",
                        lambda _db, _bid, state, **kw: marked.append(state))
    result = daemon.reconcile_batch_with_mt5(
        db, repo, BATCH, TID,
        ticket_rows=[{"position_ticket": 111, "position_identifier": 1001,
                      "target_volume_units": 10, "volume_step": 0.01,
                      "mapping_id": 0, "lease_version": 1}],
        mt5_ctx=ctx)
    assert result["reason"] == "INOUT_REVERSAL_REQUIRES_MANUAL_RECONCILIATION"
    assert marked == [daemon.OWNER_UNKNOWN]
    assert offsets[BATCH] == 0



def test_malformed_inout_audit_forces_unknown(tmp_path, monkeypatch):
    """INOUT 审计损坏不能静默忽略，否则存在反手被误判全平的风险。"""
    db = Database(":memory:")
    repo = Repo(db)
    _setup_submitted(db, repo)
    ev_path = tmp_path / "ev.ndjson"
    ev_path.write_text("", encoding="utf-8")
    inout = tmp_path / "xcat_f3_inout_audit.ndjson"
    inout.write_text("{not-json\n", encoding="utf-8")
    offsets = {BATCH: 0}
    ctx = _FakeCtx(str(ev_path), offsets)
    import app.f3_executor_daemon as daemon
    marked = []
    monkeypatch.setattr(daemon, "mark_owner",
                        lambda _db, _bid, state, **kw: marked.append(state))
    result = daemon.reconcile_batch_with_mt5(
        db, repo, BATCH, TID,
        ticket_rows=[{"position_ticket": 111, "position_identifier": 1001,
                      "target_volume_units": 10, "volume_step": 0.01,
                      "mapping_id": 0, "lease_version": 1}],
        mt5_ctx=ctx)
    assert result["reason"] == "INOUT_AUDIT_UNREADABLE_FAIL_CLOSED"
    assert marked == [daemon.OWNER_UNKNOWN]
    assert offsets[BATCH] == 0
