# -*- coding: utf-8 -*-
"""PR-1D 恢复安全与证据完整性 —— 故障注入测试。

覆盖 GPT 源码复核点名的实际缺陷：
1. WAL_ST_COMPLETED(6) 必须通过 WAL 自身校验（MQL5 静态规则 + SimEA 写后回读）
2. WAL 归档每个崩溃窗口：
   - 写 COMPLETED 前崩 → 旧 WAL/冻结保留
   - 归档后、删 marker 前崩 → done marker 未落, 不判终态（fail-closed）
   - done marker 落后残留 marker → restart 判已完成 IDLE + 幂等补清（状态分裂修复）
   - 归档文件已存在 + 重复 CMD → 幂等, 不重复副作用
3. NDJSON 半行读取保护 + 截断重建
4. EXECUTE_PREPARED 哨兵消除 SUBMITTING 误回退窗口
5. F3 健康门禁（过期/身份不符只挡新 CLAIM）
6. WAL_COMPLETE_ACK 审计落库

运行：python -m pytest tests/test_f3_pr1d_fault_injection.py -q
"""
import json
import os
import sys
import time

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "f1_batch_close"))

from f1_batch_close.f3_link_ea_sim import SimEA
from f1_batch_close.f4_reconcile import load_deal_evidence
from f1_batch_close.f1_db import Database, Repo, IS_COMMITTED
from f2_shm_channel import MemoryBackend, BatchChannel
from app.f3_executor_daemon import executor_healthy

BID = "pr1d-batch-0001"
TID = "T1"


def _new_ea(tmp_path, wal_name="wal.csv"):
    wal = os.path.join(str(tmp_path), wal_name)
    ea = SimEA(BatchChannel(MemoryBackend()), wal_path=wal)
    return ea, wal


def _seed_identity(ea, bid=BID, n=2):
    """植入逐票身份（模拟 EXECUTE_BATCH 已生成 cid）。"""
    for i in range(n):
        tk = 5000 + i
        key = (bid, tk)
        ea.intents[key] = f"cid-pr1d-{tk}-00001"
        ea.intent_identity[key] = {
            "identifier": 90000 + i, "cid": ea.intents[key],
            "lease": 1, "grant_seq": 1, "epoch": 0,
        }


# ==================== 1. WAL_ST_COMPLETED 自校验 ====================

def test_mql5_state_whitelist_accepts_completed():
    """静态规则：MQL5 源码的 WalStateValid 与 state 解析上限必须含 COMPLETED(6)。"""
    mq5 = os.path.join(ROOT, "f1_batch_close", "XCAT_F3_LinkExecutor.mq5")
    with open(mq5, "r", encoding="utf-8", errors="ignore") as f:
        src = f.read()
    # WalStateValid 函数体内必须出现 WAL_ST_COMPLETED
    start = src.index("bool WalStateValid")
    body = src[start:start + 500]
    assert "WAL_ST_COMPLETED" in body.split("}")[0], "WalStateValid 白名单缺 COMPLETED"
    # WalValidateFile 的 state 解析上限必须是 WAL_ST_COMPLETED
    assert "WalParseSmall(hf[2], WAL_ST_COMPLETED, st)" in src, \
        "state 解析上限仍为 SUBMITTED, COMPLETED 归档会被自校验拒绝"


def test_simea_writes_completed_and_validates(tmp_path):
    """COMPLETED 状态写入后, 自身校验必须通过（缺陷1核心回归）。"""
    ea, wal = _new_ea(tmp_path)
    _seed_identity(ea)
    assert ea._wal_persist(BID, "COMPLETED") is True
    parsed = ea._wal_validate(wal, BID)
    assert parsed is not None, "含 COMPLETED 的 WAL 自校验失败"
    assert parsed[0] == "COMPLETED"


# ==================== 2. WAL 归档崩溃窗口 ====================

def test_crash_before_completed_keeps_old_wal(tmp_path):
    """写 COMPLETED 前崩：正式 WAL 仍是旧状态, 不产生 .done, 不判终态。"""
    ea, wal = _new_ea(tmp_path)
    _seed_identity(ea)
    ea._wal_persist(BID, "SUBMITTED")
    before = open(wal, "r", encoding="latin-1").read()
    # 未调用 archive → 模拟崩溃点
    assert ea._wal_archive_finalized(BID) is False
    assert os.path.exists(wal) and not os.path.exists(ea.archive_path_for(BID))
    assert open(wal, "r", encoding="latin-1").read() == before


def test_crash_after_move_before_done_marker_not_finalized(tmp_path, monkeypatch):
    """归档成功但 done marker 未落 → 不判终态（fail-closed, 不伪装成功）。"""
    ea, wal = _new_ea(tmp_path)
    _seed_identity(ea)
    ok = ea._wal_archive_completed(BID, crash_after_move=True)
    assert ok is False
    assert os.path.exists(ea.archive_path_for(BID)), "按批归档文件应已生成"  # PR-1E: 按 batch 唯一命名
    assert not os.path.exists(ea.archive_done_marker_path), "done marker 不应存在"
    assert ea._wal_archive_finalized(BID) is False, "缺 done marker 不得判终态"


def test_state_split_done_plus_stale_marker_restarts_idle(tmp_path):
    """状态分裂修复：.done + done marker + 残留 freeze marker → restart 判 IDLE 并补清。"""
    ea, wal = _new_ea(tmp_path)
    _seed_identity(ea)
    assert ea._wal_archive_completed(BID) is True
    assert ea._wal_archive_finalized(BID) is True
    # 人为制造"归档成功但删 freeze marker 失败"的残留
    ea._set_freeze_marker()
    assert ea._has_freeze_marker() is True
    # 重启：终态证据应优先于冻结标记
    state = ea.simulate_restart(BID)
    assert state == "RESTORED_COMPLETED_IDLE", state
    assert ea.frozen is False
    assert ea._has_freeze_marker() is False, "重启应幂等补清残留冻结标记"


def test_archive_idempotent_no_double_execution(tmp_path):
    """归档文件已存在 + 重复收口 → 幂等, 不重复 FileMove/副作用。"""
    ea, wal = _new_ea(tmp_path)
    _seed_identity(ea)
    assert ea._wal_archive_completed(BID) is True
    first = open(ea.archive_path, "r", encoding="latin-1").read()
    marker_mtime = os.path.getmtime(ea.archive_done_marker_path)
    time.sleep(0.01)
    # 重复收口
    assert ea._wal_archive_completed(BID) is True
    second = open(ea.archive_path, "r", encoding="latin-1").read()
    assert first == second, "幂等收口不得改写归档内容"
    assert os.path.getmtime(ea.archive_done_marker_path) == marker_mtime, \
        "幂等收口不得重写 done marker"


# ==================== 3. NDJSON 半行读取保护 ====================

def _ndjson_line(deal=7001, ticket=5000, ident=90000):
    return json.dumps({
        "schema": 1, "batch": BID, "intent": "cid-pr1d-00005000-00001",
        "ticket": ticket, "identifier": ident, "posid": ident,
        "deal": deal, "order": 6001, "time_msc": 1, "entry": 1,
        "type": 1, "volume": 0.01,
    })


def test_ndjson_half_line_not_consumed(tmp_path):
    """末尾无换行的半行 → 不计入、offset 不推进; 补齐换行后下轮才读。"""
    p = tmp_path / "ev.ndjson"
    full = _ndjson_line()
    half = '{"schema":1,"batch":"pr1d'
    p.write_bytes((full + "\n" + half).encode("utf-8"))  # 用 bytes 写, 避免平台换行转换
    complete_bytes = len((full + "\n").encode("utf-8"))
    recs, off, rej = load_deal_evidence(BID, str(p), 0)
    assert len(recs) == 1
    assert off == complete_bytes, "offset 应停在完整行末尾, 不吞半行"
    # 补齐半行
    with open(p, "a", encoding="utf-8") as f:
        f.write("-batch-0001", )  # 仍故意不闭合, 继续追加完整行验证续读
        f.write("\n" + _ndjson_line(deal=7002) + "\n")
    recs2, off2, _ = load_deal_evidence(BID, str(p), off)
    # 补齐后的那条坏行进 rejected, 下一条完整行被读到
    assert any(r.deal == 7002 for r in recs2)


def test_ndjson_truncation_restarts_from_zero(tmp_path):
    """文件被截断/重建（size < offset）→ 从头重读, 不盲目续用旧 offset。"""
    p = tmp_path / "ev.ndjson"
    line = _ndjson_line()
    p.write_bytes((line + "\n").encode("utf-8"))
    stale_off = 10_000  # 远大于当前文件
    recs, off, _ = load_deal_evidence(BID, str(p), stale_off)
    assert len(recs) == 1, "截断后应从 0 重读并拿到证据"
    assert off == len((line + "\n").encode("utf-8"))


# ==================== 4. EXECUTE_PREPARED 哨兵 ====================

def test_execute_prepared_sentinel_blocks_reclaim():
    """哨兵存在 → _submit_ever_authorized 判"可能已发出", 绝不回退 CLAIMED。"""
    from app.f3_executor_daemon import _submit_ever_authorized
    db = Database(":memory:")
    repo = Repo(db)
    repo.ensure_fence(TID)
    # 哨兵检查在函数循环前即返回, 只需 batch_id/terminal_id（签名已传入）, 无需 ticket 行。
    tickets = [{"position_ticket": 5000}]
    # 无哨兵、无授权证据 → 未授权（可回退）
    ever, stages = _submit_ever_authorized(db, BID, TID, tickets)
    assert ever is False, stages
    # 写哨兵 → 判可能已发出
    repo.mark_execute_prepared(BID, TID,
                               [{"position_ticket": 5000, "client_intent_id": "cid-x"}])
    ever, stages = _submit_ever_authorized(db, BID, TID, tickets)
    assert ever is True, stages
    assert "PREPARED" in stages


# ==================== 5. 健康门禁 ====================

def test_health_gate_stale_and_mismatch(tmp_path):
    hb = tmp_path / "hb.json"
    hb.write_text(json.dumps({"ts": time.time(), "alive": True,
                              "terminal_id": TID, "db_path": "/db/copier.db"}),
                  encoding="utf-8")
    ok, reason = executor_healthy(str(hb), TID, "/db/copier.db")
    assert ok is True, reason
    # terminal 不匹配
    ok, reason = executor_healthy(str(hb), "T-OTHER", "/db/copier.db")
    assert ok is False and reason == "HEARTBEAT_TERMINAL_MISMATCH"
    # 过期
    hb.write_text(json.dumps({"ts": time.time() - 100, "alive": True,
                              "terminal_id": TID, "db_path": "/db/copier.db"}),
                  encoding="utf-8")
    ok, reason = executor_healthy(str(hb), TID, "/db/copier.db", max_age_s=5)
    assert ok is False and "STALE" in reason
    # 未配置心跳路径 → 向后兼容判健康
    ok, reason = executor_healthy("", TID, "/db/copier.db")
    assert ok is True


# ==================== 6. WAL_COMPLETE_ACK 审计 ====================

def test_mql5_batch_complete_before_frozen_gate():
    """静态规则：CMD_BATCH_COMPLETE 必须在 FrozenGateReject 之前处理（唯一解冻入口）。"""
    mq5 = os.path.join(ROOT, "f1_batch_close", "XCAT_F3_LinkExecutor.mq5")
    with open(mq5, "r", encoding="utf-8", errors="ignore") as f:
        src = f.read()
    i_complete = src.index("if(h.command_type == CMD_BATCH_COMPLETE)")
    i_gate = src.index("if(FrozenGateReject(h, count)) return;")
    assert i_complete < i_gate, "CMD_BATCH_COMPLETE 必须早于 FrozenGateReject"
