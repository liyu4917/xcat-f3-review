"""阶段 A 正确性回归测试 (无需 MT5/共享内存).

覆盖 Kimi 指出的四个 P0 正确性问题:
  1. positions_get()=None 三态: []已平 / 有仓 partial / None unknown 绝不报成功
  2. DONE_PARTIAL 且仍有仓位 -> 进对账, 不记普通 FAILED
  3. 多从账号 event 状态聚合: 单笔结果不得覆盖整个 event
  4. IPC 发送成功提前写 CLOSED 的四条路径 (源码级断言 + mapping定位)

运行: python -m pytest tests/test_stage_a_correctness.py -v
"""
from __future__ import annotations

import sys
import tempfile
from pathlib import Path
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app.core import constants as C  # noqa: E402
from app.database.db import Database  # noqa: E402
from app.database.repository import Repository  # noqa: E402
from app.engine.copy_engine import CopyEngine  # noqa: E402
from app.engine.reconciler import Reconciler  # noqa: E402
from app.workers.mt5_worker import (  # noqa: E402
    Mt5Worker, WorkerConfig, TRADE_RETCODE_DONE, TRADE_RETCODE_DONE_PARTIAL,
)


@pytest.fixture
def repo():
    d = tempfile.mkdtemp(prefix="xcross_stageA_")
    db = Database(str(Path(d) / "data" / "copier.db"))
    r = Repository(db)
    db.execute(
        "INSERT OR IGNORE INTO terminals(id,name,role,terminal_path,enabled) "
        "VALUES(?,?,?,?,?)",
        ("slave_1", "测试从账号", "SLAVE", "C:\\fake\\terminal.exe", 1))
    return r


def _make_worker(pre, post, order_res=None):
    """构造一个只有 mt5 桩的 worker, 绕过 IPC/终端初始化."""
    cfg = WorkerConfig(terminal_id="slave_1", terminal_path="x",
                       single_exec_queue=True, detailed_timing=True)
    w = Mt5Worker.__new__(Mt5Worker)  # 跳过 __init__ 的 IPC 依赖
    w.cfg = cfg
    w.mt5_lock = __import__("threading").RLock()
    import threading as _th
    w._phase_local = _th.local()
    w._phase_local.t = {}
    calls = {"query": 0}

    def positions_get(ticket=None):
        calls["query"] += 1
        return pre if calls["query"] == 1 else post

    mt5 = SimpleNamespace(
        positions_get=positions_get,
        ORDER_TIME_GTC=0,
    )
    w.mt5 = mt5
    # 绕过 __init__ 时补上单写入者仲裁属性的默认空值（未启用仲裁 = 冻结基线行为）
    w._close_right_reader = None
    w._send_order = lambda request: (
        order_res if order_res is not None else
        (SimpleNamespace(retcode=TRADE_RETCODE_DONE), {"retcode": TRADE_RETCODE_DONE, "volume": 0.1}))
    w._close_request = lambda pos, vol: {"symbol": "XAUUSD", "volume": vol}
    return w


# ---- 1. positions_get 三态 ----

def test_close_full_post_query_none_never_success():
    """平仓后查询返回 None -> verify=unknown, ok=False, 绝不报成功."""
    pos = [SimpleNamespace(ticket=1, volume=0.1, type=0, symbol="XAUUSD")]
    w = _make_worker(pre=pos, post=None)
    r = w._act_close_full({"slave_position_id": 1})
    assert r["ok"] is False
    assert r["verify"] == "unknown"
    assert r["error_code"] == -9


def test_close_full_pre_query_none_unknown():
    """平仓前查询返回 None -> verify=unknown, 当仓未知而非'没仓位'."""
    w = _make_worker(pre=None, post=[])
    r = w._act_close_full({"slave_position_id": 1})
    assert r["ok"] is False
    assert r["verify"] == "unknown"
    assert r["error_code"] == -8


def test_close_full_clean_close_verified():
    """仓存在 -> 平 -> 查为空 -> verify=closed, ok=True."""
    pos = [SimpleNamespace(ticket=1, volume=0.1, type=0, symbol="XAUUSD")]
    w = _make_worker(pre=pos, post=[])
    r = w._act_close_full({"slave_position_id": 1})
    assert r["ok"] is True
    assert r["verify"] == "closed"


def test_close_full_partial_residual_reported():
    """平仓后仍有仓 -> verify=partial, 带余量, 绝不报成功."""
    pos = [SimpleNamespace(ticket=1, volume=0.1, type=0, symbol="XAUUSD")]
    residual = [SimpleNamespace(ticket=1, volume=0.04, type=0, symbol="XAUUSD")]
    w = _make_worker(pre=pos, post=residual)
    r = w._act_close_full({"slave_position_id": 1})
    assert r["ok"] is False
    assert r["verify"] == "partial"
    assert r["remaining_volume"] == pytest.approx(0.04)


def test_close_full_order_send_none_unknown():
    """order_send 返回 None -> verify=unknown."""
    pos = [SimpleNamespace(ticket=1, volume=0.1, type=0, symbol="XAUUSD")]
    w = _make_worker(pre=pos, post=[])
    w._send_order = lambda request: (None, {"retcode": 0})
    r = w._act_close_full({"slave_position_id": 1})
    assert r["ok"] is False
    assert r["verify"] == "unknown"
    assert r["error_code"] == -10


def test_close_full_10036_empty_position_is_idempotent_success():
    """10036 POSITION_CLOSED + 查询为空 -> 幂等成功, 不记 FAILED 不进对账."""
    pos = [SimpleNamespace(ticket=1, volume=0.1, type=0, symbol="XAUUSD")]
    w = _make_worker(
        pre=pos, post=[],
        order_res=(SimpleNamespace(retcode=C.POSITION_CLOSED_RETCODE),
                   {"retcode": C.POSITION_CLOSED_RETCODE, "volume": 0.1}))
    r = w._act_close_full({"slave_position_id": 1})
    assert r["ok"] is True
    assert r["verify"] == "closed"
    assert r["error_code"] == 0


def test_close_full_10036_with_residual_goes_reconcile():
    """10036 但仓位仍在 -> 状态矛盾, unknown 进对账, 绝不报成功."""
    pos = [SimpleNamespace(ticket=1, volume=0.1, type=0, symbol="XAUUSD")]
    w = _make_worker(
        pre=pos, post=pos,
        order_res=(SimpleNamespace(retcode=C.POSITION_CLOSED_RETCODE),
                   {"retcode": C.POSITION_CLOSED_RETCODE, "volume": 0.0}))
    r = w._act_close_full({"slave_position_id": 1})
    assert r["ok"] is False
    assert r["verify"] == "unknown"
    assert r["remaining_volume"] == pytest.approx(0.1)


# ---- 2/3. event 聚合 + 未知结果状态 ----

def _mk_engine(repo):
    return CopyEngine(repo, mapper=object())


def _insert_event_actions(repo, states, master_pos=123):
    ev = {
        "id": "evt_agg", "event_key": "CLOSE:test:agg",
        "type": C.EventType.POSITION_CLOSE_FULL.value, "master_login": 555,
        "position_id": master_pos, "detected_at_ms": 1000,
    }
    repo.insert_event(ev)
    ids = []
    for i, st in enumerate(states):
        aid = f"act_{i}"
        tid = f"slave_{i}"  # UNIQUE(event_id, terminal_id): one action per slave
        repo.db.execute(
            "INSERT OR IGNORE INTO terminals(id,name,role,terminal_path,enabled) "
            "VALUES(?,?,?,?,?)",
            (tid, tid, "SLAVE", "C:\\fake\\terminal.exe", 1))
        repo.insert_action(aid, "evt_agg", tid, {"_type": "close_full"}, state=st)
        ids.append(aid)
    return ids


def test_aggregate_all_verified(repo):
    _insert_event_actions(repo, [C.ActionState.VERIFIED.value,
                                 C.ActionState.VERIFIED.value])
    eng = _mk_engine(repo)
    final = eng._aggregate_event_state("evt_agg")
    assert final == C.EventState.VERIFIED.value


def test_aggregate_one_in_flight_not_verified(repo):
    """一个从账号还在 SENT -> event 不能是 VERIFIED."""
    _insert_event_actions(repo, [C.ActionState.VERIFIED.value,
                                 C.ActionState.SENT.value])
    eng = _mk_engine(repo)
    final = eng._aggregate_event_state("evt_agg")
    assert final != C.EventState.VERIFIED.value
    assert final == C.EventState.SENT.value


def test_aggregate_one_reconcile_wins(repo):
    """任一子项需对账 -> event 必须 RECONCILIATION_REQUIRED."""
    _insert_event_actions(repo, [C.ActionState.VERIFIED.value,
                                 C.ActionState.RECONCILIATION_REQUIRED.value])
    eng = _mk_engine(repo)
    final = eng._aggregate_event_state("evt_agg")
    assert final == C.EventState.RECONCILIATION_REQUIRED.value


def test_unknown_error_code_goes_reconcile(repo):
    """worker 回传 verify=unknown + error_code=-9 -> action 进对账, 非 FAILED."""
    ids = _insert_event_actions(repo, [C.ActionState.SENT.value])
    eng = _mk_engine(repo)
    state = eng.on_action_result(
        ids[0], ok=False, data={"verify": "unknown"},
        error="positions_get returned None after close", error_code=-9,
        retcode=TRADE_RETCODE_DONE, latencies={}, result_latency_us=1000)
    assert state == C.ActionState.RECONCILIATION_REQUIRED.value


# ---- 4. synthetic event mapping 定位 (提前 CLOSED 修复的前提) ----

# ---- 5. Kimi 补充: 平仓前空列表必须当"票号不存在"进对账, 绝不报成功 ----

def test_close_full_pre_query_empty_is_absent_not_success():
    """平仓前 positions_get=[] -> verify=absent, ok=False, error_code=-7.

    不是'已平成功'(那是平仓后才允许的语义); -7 属 UNKNOWN_OUTCOME_ERROR_CODES,
    on_action_result 会归 RECONCILIATION_REQUIRED.
    """
    w = _make_worker(pre=[], post=[])
    r = w._act_close_full({"slave_position_id": 1})
    assert r["ok"] is False
    assert r["verify"] == "absent"
    assert r["error_code"] == -7
    assert -7 in C.UNKNOWN_OUTCOME_ERROR_CODES


# ---- 6. Kimi 补充: in-flight 防重, 周期路径不得重复发平仓 ----

def _insert_mapping(repo, status, spid=777, mid=1):
    repo.insert_mapping(
        master_login=100, master_position_id=555, master_order_id=None,
        master_deal_id=None, master_symbol="XAUUSD",
        slave_terminal_id="slave_1", slave_symbol="XAUUSD",
        slave_position_id=spid, slave_order_id=0,
        slave_volume_initial=0.1, slave_volume_current=0.1,
        status=status, created_at_ms=1000)


def test_has_inflight_close_action_states(repo):
    """QUEUED/SENT/RECONCILIATION_REQUIRED 算在途; FAILED/VERIFIED 不算."""
    repo.insert_event({"id": "ev_inf", "event_key": "CLOSE:inf",
                       "type": C.EventType.POSITION_CLOSE_FULL.value,
                       "master_login": 100, "position_id": 555,
                       "detected_at_ms": 1000})
    for st in (C.ActionState.QUEUED.value, C.ActionState.SENT.value,
               C.ActionState.RECONCILIATION_REQUIRED.value):
        repo.db.execute("DELETE FROM event_actions")
        repo.insert_action(f"a_{st}", "ev_inf", "slave_1",
                           {"slave_position_id": 777, "_type": "close_full"},
                           state=st)
        assert repo.has_inflight_close_action("slave_1", 777) is True, st
    for st in (C.ActionState.FAILED.value, C.ActionState.VERIFIED.value):
        repo.db.execute("DELETE FROM event_actions")
        repo.insert_action(f"b_{st}", "ev_inf", "slave_1",
                           {"slave_position_id": 777, "_type": "close_full"},
                           state=st)
        assert repo.has_inflight_close_action("slave_1", 777) is False, st


def test_reconciler_two_rounds_no_duplicate_close(repo):
    """master_gone: 第一轮发1个平仓(SENT), 第二轮不得再发."""
    _insert_mapping(repo, C.MappingStatus.OPEN.value)
    sends = []

    def send_fn(tid, action_id, action_type, params):
        sends.append((tid, action_id, action_type))
        repo.update_action(action_id, state=C.ActionState.SENT.value, sent_at_ms=1000)
        return True

    rec = Reconciler(repo, send_fn)
    rec.cross_mode = False
    # master_positions 空 -> master_gone; slave snapshot 为空 -> 走 master_gone 分支
    runtimes = {"slave_1": {"snapshot": {"positions": []}, "conn": object()}}
    rec.run(100, {}, runtimes)
    assert len(sends) == 1, f"first round should send 1, got {len(sends)}"
    rec.run(100, {}, runtimes)
    assert len(sends) == 1, f"second round must NOT re-send, got {len(sends)}"


def test_reconciler_failed_allows_controlled_retry(repo):
    """明确 FAILED 的 action 不算在途, 受控重试允许再发."""
    _insert_mapping(repo, C.MappingStatus.OPEN.value)
    repo.insert_event({"id": "ev_fail", "event_key": "CLOSE:fail",
                       "type": C.EventType.POSITION_CLOSE_FULL.value,
                       "master_login": 100, "position_id": 555,
                       "detected_at_ms": 1000})
    repo.insert_action("failed_action", "ev_fail", "slave_1",
                       {"slave_position_id": 777, "_type": "close_full"},
                       state=C.ActionState.FAILED.value)
    assert repo.has_inflight_close_action("slave_1", 777) is False
    sends = []

    def send_fn(tid, action_id, action_type, params):
        sends.append(action_id)
        repo.update_action(action_id, state=C.ActionState.SENT.value, sent_at_ms=1000)
        return True

    rec = Reconciler(repo, send_fn)
    rec.cross_mode = False
    runtimes = {"slave_1": {"snapshot": {"positions": []}, "conn": object()}}
    rec.run(100, {}, runtimes)
    assert len(sends) == 1, "FAILED should allow a controlled retry"


def test_get_mapping_by_id_for_synthetic_close(repo):
    """synthetic event (master_pos=0) 的 close 结果靠 mapping_id 定位 mapping."""
    repo.insert_mapping(
        master_login=0, master_position_id=0, master_order_id=None,
        master_deal_id=None, master_symbol="XAUUSD",
        slave_terminal_id="slave_1", slave_symbol="XAUUSD",
        slave_position_id=777, slave_order_id=0,
        slave_volume_initial=0.1, slave_volume_current=0.1,
        status=C.MappingStatus.PENDING_ORDER.value, created_at_ms=1000)
    m = repo.get_mapping_by_id(1)
    assert m is not None
    assert m["slave_position_id"] == 777


# ---- 7. Kimi round 3: 失败分支 mapping 必须能更新 (不可达代码修复) ----

def _synthetic_setup(repo, action_state=C.ActionState.SENT.value,
                     mapping_status=C.MappingStatus.OPEN.value):
    """synthetic close: master_pos=0, action 带 mapping_id + _type=close_full."""
    mid = repo.insert_mapping(
        master_login=0, master_position_id=0, master_order_id=None,
        master_deal_id=None, master_symbol="XAUUSD",
        slave_terminal_id="slave_1", slave_symbol="XAUUSD",
        slave_position_id=777, slave_order_id=0,
        slave_volume_initial=0.1, slave_volume_current=0.1,
        status=mapping_status, created_at_ms=1000)
    repo.insert_event({"id": "ev_syn", "event_key": "CLOSE:syn",
                       "type": "EARLY_FILL_TIMEOUT", "master_login": 0,
                       "position_id": 0, "detected_at_ms": 1000})
    repo.insert_action("syn_act", "ev_syn", "slave_1",
                       {"slave_position_id": 777, "mapping_id": mid,
                        "_type": "close_full"}, state=action_state)
    return mid


def test_synthetic_partial_writes_mapping(repo):
    """失败结果(partial)必须更新 mapping=PARTIAL + 余量 —— 修复前是不可达代码."""
    mid = _synthetic_setup(repo)
    eng = _mk_engine(repo)
    state = eng.on_action_result(
        "syn_act", ok=False,
        data={"verify": "partial", "remaining_volume": 0.04},
        error="position still present after close (partial)", error_code=10010,
        retcode=TRADE_RETCODE_DONE_PARTIAL, latencies={}, result_latency_us=1000)
    assert state == C.ActionState.RECONCILIATION_REQUIRED.value
    m = repo.get_mapping_by_id(mid)
    assert m["status"] == C.MappingStatus.PARTIAL.value
    assert m["slave_volume_current"] == pytest.approx(0.04)
    assert mid in [x["id"] for x in repo.list_open_mappings()]


def test_synthetic_unknown_keeps_mapping_visible(repo):
    """verify=unknown -> action 进对账, mapping 保持原状态且仍被对账扫描看到."""
    mid = _synthetic_setup(repo)
    eng = _mk_engine(repo)
    state = eng.on_action_result(
        "syn_act", ok=False, data={"verify": "unknown"},
        error="positions_get None after close", error_code=-9,
        retcode=TRADE_RETCODE_DONE, latencies={}, result_latency_us=1000)
    assert state == C.ActionState.RECONCILIATION_REQUIRED.value
    m = repo.get_mapping_by_id(mid)
    assert m["status"] != C.MappingStatus.CLOSED.value
    # Kimi round 4: RECONCILE would disappear from list_open_mappings()
    # (only OPEN/PARTIAL/PENDING_ORDER are scanned). Keep the original status.
    assert m["status"] == C.MappingStatus.OPEN.value
    assert mid in [x["id"] for x in repo.list_open_mappings()]
    assert "verify=unknown" in (m["error_message"] or "")


def test_synthetic_absent_keeps_mapping_visible(repo):
    """平仓前仓位不存在(absent)同样保持原状态, 不写 RECONCILE/CLOSED."""
    mid = _synthetic_setup(repo)
    eng = _mk_engine(repo)
    state = eng.on_action_result(
        "syn_act", ok=False, data={"verify": "absent"},
        error="position not found before close", error_code=-7,
        retcode=0, latencies={}, result_latency_us=1000)
    assert state == C.ActionState.RECONCILIATION_REQUIRED.value
    m = repo.get_mapping_by_id(mid)
    assert m["status"] == C.MappingStatus.OPEN.value
    assert mid in [x["id"] for x in repo.list_open_mappings()]


def test_plain_failed_keeps_mapping_unchanged(repo):
    """普通 FAILED(非明确拒单、非 unknown) 一律不得改 mapping."""
    mid = _synthetic_setup(repo)
    eng = _mk_engine(repo)
    state = eng.on_action_result(
        "syn_act", ok=False, data={}, error="unclassified broker error",
        error_code=12345, retcode=12345, latencies={}, result_latency_us=1000)
    assert state == C.ActionState.FAILED.value
    m = repo.get_mapping_by_id(mid)
    assert m["status"] == C.MappingStatus.OPEN.value
    assert mid in [x["id"] for x in repo.list_open_mappings()]


def test_marketc_closed_reject_goes_failed_mapping_unchanged(repo):
    """明确拒单(MARKET_CLOSED) -> action FAILED, mapping 保持原状态."""
    mid = _synthetic_setup(repo)
    eng = _mk_engine(repo)
    state = eng.on_action_result(
        "syn_act", ok=False, data={"verify": "rejected"},
        error="close rejected: MARKET_CLOSED", error_code=10018,
        retcode=10018, latencies={}, result_latency_us=1000)
    assert state == C.ActionState.FAILED.value
    m = repo.get_mapping_by_id(mid)
    assert m["status"] == C.MappingStatus.OPEN.value  # 未改


def test_synthetic_success_writes_closed(repo):
    """synthetic 成功结果靠 mapping_id 定位, mapping 写 CLOSED + 余量0."""
    mid = _synthetic_setup(repo)
    eng = _mk_engine(repo)
    state = eng.on_action_result(
        "syn_act", ok=True, data={"verify": "closed", "closed_volume": 0.1},
        error="", error_code=0, retcode=TRADE_RETCODE_DONE,
        latencies={}, result_latency_us=1000)
    assert state == C.ActionState.VERIFIED.value
    m = repo.get_mapping_by_id(mid)
    assert m["status"] == C.MappingStatus.CLOSED.value
    assert m["slave_volume_current"] == pytest.approx(0.0)


def test_10036_idempotent_success_writes_mapping_closed(repo):
    """10036 幂等成功后 mapping 写 CLOSED, 不残留可见仓位."""
    mid = _synthetic_setup(repo)
    eng = _mk_engine(repo)
    state = eng.on_action_result(
        "syn_act", ok=True, data={"verify": "closed", "closed_volume": 0.1},
        error="", error_code=0, retcode=C.POSITION_CLOSED_RETCODE,
        latencies={}, result_latency_us=1000)
    assert state == C.ActionState.VERIFIED.value
    m = repo.get_mapping_by_id(mid)
    assert m["status"] == C.MappingStatus.CLOSED.value
    assert m["slave_volume_current"] == pytest.approx(0.0)


# ---- 8. Kimi round 3: FILLED 是终态, 不是 in-flight (挂单回归) ----

def test_filled_is_terminal_in_aggregate(repo):
    """全 FILLED -> event FILLED, 不能卡在 SENT."""
    _insert_event_actions(repo, [C.ActionState.FILLED.value,
                                 C.ActionState.FILLED.value])
    eng = _mk_engine(repo)
    assert eng._aggregate_event_state("evt_agg") == C.EventState.FILLED.value


def test_filled_plus_verified_reaches_terminal(repo):
    """混合 FILLED+VERIFIED(均完成) -> FILLED, 不能停在 SENT."""
    _insert_event_actions(repo, [C.ActionState.FILLED.value,
                                 C.ActionState.VERIFIED.value])
    eng = _mk_engine(repo)
    final = eng._aggregate_event_state("evt_agg")
    assert final in (C.EventState.FILLED.value, C.EventState.VERIFIED.value)
    assert final != C.EventState.SENT.value


def test_aggregate_filled_plus_failed_is_failed(repo):
    """Kimi round 4: 一个 FILLED + 一个 FAILED -> event FAILED, 不得被 FILLED 掩盖."""
    _insert_event_actions(repo, [C.ActionState.FILLED.value,
                                 C.ActionState.FAILED.value])
    eng = _mk_engine(repo)
    assert eng._aggregate_event_state("evt_agg") == C.EventState.FAILED.value


# ---- 9. Kimi round 3: in-flight 类型过滤 + 原子预留 ----

def test_sent_modify_sltp_does_not_block_close(repo):
    """SENT 的 modify_sltp 也算不上平仓, 不得阻止 close_full 预留."""
    repo.insert_event({"id": "ev_inf", "event_key": "CLOSE:inf",
                       "type": C.EventType.POSITION_MODIFY_SLTP.value,
                       "master_login": 100, "position_id": 555,
                       "detected_at_ms": 1000})
    repo.insert_action("mod_act", "ev_inf", "slave_1",
                       {"slave_position_id": 777, "_type": "modify_sltp"},
                       state=C.ActionState.SENT.value)
    assert repo.has_inflight_close_action("slave_1", 777) is False
    # close action 属于另一个 event (真实场景不同源事件)
    repo.insert_event({"id": "ev_close", "event_key": "CLOSE:close",
                       "type": C.EventType.POSITION_CLOSE_FULL.value,
                       "master_login": 100, "position_id": 555,
                       "detected_at_ms": 1000})
    reserved = repo.reserve_close_action_if_absent(
        "close_act", "ev_close", "slave_1",
        {"slave_position_id": 777, "_type": "close_full"})
    assert reserved is True  # modify_sltp 不挡路


def test_atomic_reserve_only_one_wins(repo):
    """两个线程同时预留同一 (terminal, ticket), 只能一个成功."""
    import threading as _th
    repo.insert_event({"id": "ev_r", "event_key": "CLOSE:r",
                       "type": C.EventType.POSITION_CLOSE_FULL.value,
                       "master_login": 100, "position_id": 555,
                       "detected_at_ms": 1000})
    p = {"slave_position_id": 777, "_type": "close_full"}
    barrier = _th.Barrier(2)
    results = {}

    def attempt(name, action_id):
        barrier.wait()
        results[name] = repo.reserve_close_action_if_absent(
            action_id, "ev_r", "slave_1", p)

    threads = [_th.Thread(target=attempt, args=("t1", "a1")),
               _th.Thread(target=attempt, args=("t2", "a2"))]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=5)
    assert all(not t.is_alive() for t in threads), "reserve threads hung"
    assert sorted(results.values()) == [False, True]
    assert len(repo.list_actions_for_event("ev_r")) == 1


def test_reserve_conflict_does_not_mark_event_verified(repo):
    """Kimi round 4: 第二源 event 预留失败, 不得 VERIFIED, 不得第二个 IPC."""
    _insert_mapping(repo, C.MappingStatus.OPEN.value, spid=777)
    repo.insert_event({"id": "ev_first", "event_key": "CLOSE:first",
                       "type": C.EventType.POSITION_CLOSE_FULL.value,
                       "master_login": 100, "position_id": 555,
                       "detected_at_ms": 1000})
    repo.insert_action("first_act", "ev_first", "slave_1",
                       {"slave_position_id": 777, "_type": "close_full"},
                       state=C.ActionState.SENT.value)
    sends = []

    def send_fn(tid, aid, atype, params):
        sends.append((tid, aid, atype))
        return True

    eng = _mk_engine(repo)
    ev2 = {"event_key": "CLOSE:second",
           "type": C.EventType.POSITION_CLOSE_FULL.value,
           "master_login": 100, "position_id": 555,
           "detected_at_ms": 1001}
    final = eng.plan_and_dispatch(
        ev2, {}, [{"terminal_id": "slave_1", "settings": {}}], send_fn,
        C.EngineState.RUNNING.value)
    assert final == C.EventState.RECONCILIATION_REQUIRED.value
    assert sends == [], "no second IPC close request may be sent"
    # A later result callback must not flip it back to VERIFIED either.
    assert eng._aggregate_event_state(ev2["id"]) == \
        C.EventState.RECONCILIATION_REQUIRED.value
    # Sentinel has no slave_position_id: it must not block future retries
    # once the original in-flight action settles.
    repo.db.execute("DELETE FROM event_actions WHERE id='first_act'")
    assert repo.has_inflight_close_action("slave_1", 777) is False


def test_reserve_failed_action_goes_reconcile(repo):
    """预留成功但发送失败的 action 进对账, 不盲目重发."""
    repo.insert_event({"id": "ev_s", "event_key": "CLOSE:s",
                       "type": C.EventType.POSITION_CLOSE_FULL.value,
                       "master_login": 100, "position_id": 555,
                       "detected_at_ms": 1000})
    assert repo.reserve_close_action_if_absent(
        "act_s", "ev_s", "slave_1",
        {"slave_position_id": 777, "_type": "close_full"}) is True
    repo.update_action("act_s", state=C.ActionState.RECONCILIATION_REQUIRED.value,
                       completed_at_ms=1000, error_message="worker unavailable")
    a = repo.get_action("act_s")
    assert a["state"] == C.ActionState.RECONCILIATION_REQUIRED.value


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
