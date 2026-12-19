# -*- coding: utf-8 -*-
"""
F3 方案 C · GPT 第四轮（公开仓库 main @ bb6f576）最终补充整改验收（9 项）

对应 GPT 第四轮复核的 2 P0 + 1 P1 + 必须增加的 9 项测试：
  P0-1 WAL 替换真正原子化（MoveFileExW REPLACE_EXISTING，不先删正式文件）
       → 正式缺失但 TMP 存在不得当作无 WAL；替换前/中/后崩溃测试
  P0-2 WAL 完整快照整体校验（checksum 覆盖 batch/state/expected/count/逐票）
       → state 白名单；篡改 state/batch/expected/count/字段一律 UNKNOWN/FROZEN
  P1-1 Worker 拒绝路径闭环（请求解析/票数/逐票/DB 事务统一异常域）
       → 缺 ticket/重复 ticket/票数不一致明确下发 CMD8，且不重新授权/下单

证据分层：
    - 文件 WAL 测试直接驱动 SimEA._wal_persist / _wal_validate / _wal_load，与 MQL5 v2.30
    WalPersistAll / WalValidateFile / WalRestore 同构（整数 state + FNV checksum + 严格数字解析 +
    tmp 崩溃窗口检测）。
  - MQL5 原生 API（MoveFileExW / WalStateValid）以源码断言覆盖。
  - 真机 MQL5 EA 原子替换四场景仍需单独执行（f3_wal_restart_mt5.md），本文件不冒充。

运行：python -m pytest test_f3_gpt4.py -q
"""
import os
import tempfile
import threading
import time

import pytest

from f1_db import Database, Repo
from f1_handoff import new_uuid
from f2_shm_channel import MemoryBackend, BatchChannel
from f3_link import (
    BatchLinkController, CMD_CALL_AUTHORIZED, CMD_CALL_AUTH_REJECTED,
    CMD_EMERGENCY_NOTICE, AckMismatch,
)
from f3_link_ea_sim import SimEA

TID = "TERM-GPT4"


def make_targets(n, *, base_ticket=4101, base_ident=91001):
    return [{
        "ticket": base_ticket + i, "identifier": base_ident + i,
        "mapping_id": 300 + i, "symbol": "ETHUSD", "side": "SELL",
        "volume": 0.01, "step": 0.01, "units": 1,
        "remaining_units": 1, "snapshot_version": 1,
    } for i in range(n)]


def build_env(targets, batch_id, *, wal_path=None):
    backend = MemoryBackend()
    ch = BatchChannel(backend)
    db = Database(":memory:")
    repo = Repo(db)
    repo.ensure_fence(TID)
    ea = SimEA(ch, verbose=False, wal_path=wal_path)
    ea.auto_request = False   # 手动控制临界点时序（与 test_f3_gpt3 一致）
    stop = threading.Event()

    def loop():
        while not stop.is_set():
            ea.poll_once()
            time.sleep(0.003)

    th = threading.Thread(target=loop, daemon=True)
    th.start()
    ctrl = BatchLinkController(ch, db, repo, batch_id, TID, new_uuid(), targets)
    return dict(ctrl=ctrl, db=db, repo=repo, ea=ea, stop=stop, th=th)


def finish(env):
    env["stop"].set()
    env["th"].join(timeout=2)
    env["db"].close()


def advance_to_grant(env):
    ctrl, ea = env["ctrl"], env["ea"]
    ctrl.prepare()
    ctrl.send_execute_and_collect_intents()
    ctrl.commit_and_grant()
    ctrl.submit_intents()


def auth_ticket(ti, ctrl):
    return ctrl._full_ticket({
        "position_ticket": ti.ticket, "position_identifier": ti.identifier,
        "f3_grant_seq": ti.grant_seq, "f3_lease_version": ti.lease_version,
        "f3_emergency_epoch": ti.grant_epoch,
        "f3_client_intent_id": ti.client_intent_id,
    })


def write_wal(wal, content):
    with open(wal, "w", encoding="utf-8", newline="\n") as f:
        f.write(content)


def read_wal(wal):
    with open(wal, "r", encoding="latin-1") as f:
        return f.read()


def make_raw_wal(batch_id, state_str, rows):
    """按 MQL5 v2.30 同构格式手工构造 WAL（整数 state + FNV checksum），供篡改测试使用。
    rows: [(ticket, ident, cid, lease, gseq, epoch, req, aut), ...]"""
    code = SimEA.WAL_ST[state_str]
    body = "".join(f"{batch_id}|{t}|{ident}|{cid}|{lease}|{gseq}|{ep}|{rq}|{au}\n"
                   for (t, ident, cid, lease, gseq, ep, rq, au) in rows)
    head = f"WAL2|{batch_id}|{code}|{len(rows)}|{len(rows)}|"
    return head + SimEA._wal_checksum(head, body) + "\n" + body


# ============================================================ 崩溃测试 1/2/3/4
def test_g4_01_formal_deleted_before_replace_crash():
    """崩溃场景1：正式 WAL 已删、TMP 已写完但替换前崩溃 → 不当作无 WAL，整批 UNKNOWN。"""
    with tempfile.TemporaryDirectory() as d:
        wal = os.path.join(d, "wal.csv")
        env = build_env(make_targets(3), "g4-crash1", wal_path=wal)
        ctrl, ea = env["ctrl"], env["ea"]
        try:
            advance_to_grant(env)
            assert ea.enter_critical_and_request("g4-crash1") is True
            good = read_wal(wal)
            # 模拟"删正式文件后崩溃"：正式不存在，TMP 存在（合法快照）
            os.remove(wal)
            write_wal(wal + ".tmp", good)
            assert ea._wal_load("g4-crash1") is None, "正式缺失+TMP存在不得当作无 WAL"
            state = ea.simulate_restart("g4-crash1")
            assert state == "UNKNOWN_TMP_RECOVERING", f"应 UNKNOWN_TMP, 实际 {state}"
            assert ea.unknown_recovering and ea.frozen
            # 该状态下旧 CMD7 零下单
            tickets = [auth_ticket(ti, ctrl) for ti in ctrl.result.intents]
            ctrl._cw.write(command_type=CMD_CALL_AUTHORIZED, batch_id="g4-crash1", tickets=tickets)
            time.sleep(0.15)
            assert ea.orders_placed == 0
        finally:
            finish(env)


def test_g4_02_tmp_written_before_replace_crash():
    """崩溃场景2：TMP 已写完、替换前崩溃（正式仍是旧快照）→ 一律 UNKNOWN，不采用旧快照放行。"""
    with tempfile.TemporaryDirectory() as d:
        wal = os.path.join(d, "wal.csv")
        env = build_env(make_targets(3), "g4-crash2", wal_path=wal)
        ctrl, ea = env["ctrl"], env["ea"]
        try:
            advance_to_grant(env)
            assert ea.enter_critical_and_request("g4-crash2") is True
            good = read_wal(wal)
            # 模拟"替换前崩溃"：正式文件是旧的（无 requested），TMP 是新的（requested=1）
            old = good.replace("|1\n", "|0\n")  # 粗略构造旧态；重点是 tmp 存在即 UNKNOWN
            write_wal(wal, old)
            write_wal(wal + ".tmp", good)
            assert ea._wal_load("g4-crash2") is None
            state = ea.simulate_restart("g4-crash2")
            assert state.startswith("UNKNOWN"), f"tmp 残留必须 UNKNOWN, 实际 {state}"
            assert ea.unknown_recovering
        finally:
            finish(env)


def test_g4_03_after_replace_crash_precise_restore():
    """崩溃场景3：替换后崩溃（正式完整、无 TMP）→ 按快照精确恢复，不重发重授权。"""
    with tempfile.TemporaryDirectory() as d:
        wal = os.path.join(d, "wal.csv")
        env = build_env(make_targets(3), "g4-crash3", wal_path=wal)
        ea = env["ea"]
        try:
            advance_to_grant(env)
            assert ea.enter_critical_and_request("g4-crash3") is True
            tmp = wal + ".tmp"
            if os.path.exists(tmp):
                os.remove(tmp)  # 替换成功不会残留 tmp
            loaded = ea._wal_load("g4-crash3")
            assert loaded is not None
            state, rows = loaded
            assert len(rows) == 3 and all(r["requested"] for r in rows)
            rst = ea.simulate_restart("g4-crash3")
            assert rst.startswith("UNKNOWN"), f"在途快照恢复应 UNKNOWN, 实际 {rst}"
            assert ea.unknown_recovering and ea.orders_placed == 0
        finally:
            finish(env)


def test_g4_04_formal_missing_tmp_present():
    """崩溃场景4：正式 WAL 缺失但 TMP 存在 → 不得当作没有批次，整批 UNKNOWN/FROZEN。"""
    with tempfile.TemporaryDirectory() as d:
        wal = os.path.join(d, "wal.csv")
        # tmp 残留即不得当无 WAL（内容合法也一律 UNKNOWN）；用 v2.30 同构格式构造
        snapshot = make_raw_wal("g4-missing", "GRANTED", [
            (4101, 91001, "cid-cid-cid-1234", 1, 1, 1, 1, 0),
        ])
        write_wal(wal + ".tmp", snapshot)
        assert not os.path.exists(wal)
        ea = SimEA(BatchChannel(MemoryBackend()), wal_path=wal)
        assert ea._wal_load("g4-missing") is None
        state = ea.simulate_restart("g4-missing")
        assert state == "UNKNOWN_TMP_RECOVERING"
        assert ea.frozen and ea.unknown_recovering


# ============================================================ 头部校验 5/6/7
def _valid_wal_two_rows():
    # v2.30 同构：整数 state=1(GRANTED) + FNV checksum
    return make_raw_wal("g4-head", "GRANTED", [
        (4101, 91001, "cid-cid-cid-0001", 1, 1, 1, 1, 0),
        (4102, 91002, "cid-cid-cid-0002", 2, 2, 2, 1, 0),
    ])


def test_g4_05_tamper_state_body_unchanged_rejected():
    """校验5：修改 WAL 首行 state，逐票数据不变 → checksum 覆盖 state，必须拒绝。"""
    with tempfile.TemporaryDirectory() as d:
        wal = os.path.join(d, "wal.csv")
        good = _valid_wal_two_rows()
        lines = good.splitlines()
        assert lines[0].startswith("WAL2|g4-head|1|")
        lines[0] = lines[0].replace("|1|", "|5|", 1)  # 合法整数 state(GRANTED→SUBMITTED) 但 checksum 变
        write_wal(wal, "\n".join(lines) + "\n")
        ea = SimEA(BatchChannel(MemoryBackend()), wal_path=wal)
        assert ea._wal_load("g4-head") is None, "state 篡改（body 不变）也必须被 checksum 拒绝"
        assert ea.simulate_restart("g4-head") == "UNKNOWN_CORRUPT_WAL"


@pytest.mark.parametrize("field,old,new", [
    ("batch", "g4-head", "g4-other"),
    ("expected", "|1|2|2|", "|1|3|2|"),
    ("count", "|1|2|2|", "|1|2|3|"),
])
def test_g4_06_tamper_batch_expected_count_rejected(field, old, new):
    """校验6：修改 batch_id / expected_count / record_count → 整批拒绝。"""
    with tempfile.TemporaryDirectory() as d:
        wal = os.path.join(d, "wal.csv")
        lines = _valid_wal_two_rows().splitlines()
        lines[0] = lines[0].replace(old, new, 1)
        if field == "batch":  # 逐票 batch 也要一起改才能测首行 batch 一致性；不改也应拒绝
            pass
        write_wal(wal, "\n".join(lines) + "\n")
        ea = SimEA(BatchChannel(MemoryBackend()), wal_path=wal)
        assert ea._wal_load("g4-head") is None, f"{field} 篡改必须拒绝"


@pytest.mark.parametrize("mode", [
    "illegal_state", "bad_field", "short_cid", "duplicate_ticket",
])
def test_g4_07_corrupt_field_or_illegal_state(mode):
    """校验7：损坏字段或非法 state → 整批 UNKNOWN/FROZEN，绝不恢复为 GRANTED。"""
    with tempfile.TemporaryDirectory() as d:
        wal = os.path.join(d, "wal.csv")
        lines = _valid_wal_two_rows().splitlines()
        if mode == "illegal_state":
            lines[0] = lines[0].replace("|1|", "|99|", 1)  # 非法整数 state=99
        elif mode == "bad_field":
            lines[1] = lines[1].replace("cid-cid-cid-0001|1|1|1|1|0",
                                       "cid-cid-cid-0001|1|1|1|7|0", 1)  # req=7 非法
        elif mode == "short_cid":
            lines[1] = lines[1].replace("cid-cid-cid-0001", "x", 1)
        elif mode == "duplicate_ticket":
            lines[2] = lines[2].replace("|4102|", "|4101|", 1)
        write_wal(wal, "\n".join(lines) + "\n")
        ea = SimEA(BatchChannel(MemoryBackend()), wal_path=wal)
        assert ea._wal_load("g4-head") is None, f"{mode} 必须拒绝"
        assert ea.simulate_restart("g4-head") == "UNKNOWN_CORRUPT_WAL"


# ============================================================ Worker 拒绝闭环 8/9
@pytest.mark.parametrize("bad_mode", ["missing_ticket", "duplicate_ticket", "count_mismatch"])
def test_g4_08_worker_malformed_request_sends_cmd8(bad_mode):
    """校验8：请求缺 ticket / 重复 ticket / 票数不一致 → worker 明确下发 CMD8。"""
    env = build_env(make_targets(3), f"g4-rej-{bad_mode}")
    ctrl, ea = env["ctrl"], env["ea"]
    try:
        advance_to_grant(env)
        good_req = dict(ctrl.result.auth_request) if ctrl.result.auth_request else {
            "batch_id": f"g4-rej-{bad_mode}", "ack_type": 11,
            "items": [auth_ticket(ti, ctrl) for ti in ctrl.result.intents],
        }
        items = [dict(it) for it in good_req["items"]]
        if bad_mode == "missing_ticket":
            items = items[:-1]  # 缺一张票
        elif bad_mode == "duplicate_ticket":
            items = items + [dict(items[0])]
        else:
            items = items[:1]   # 票数不一致（少于期望）
        malformed = dict(good_req)
        malformed["batch_id"] = f"g4-rej-{bad_mode}"  # 确保 identifiable → 发 CMD8
        malformed["items"] = items

        captured = []
        orig_write = ctrl._cw.write

        def spy(**kw):
            captured.append(kw.get("command_type"))
            return orig_write(**kw)

        ctrl._cw.write = spy
        ctrl.result.auth_request = malformed
        with pytest.raises(Exception):
            ctrl.authorize_on_request()
        assert CMD_CALL_AUTH_REJECTED in captured, f"{bad_mode} 必须下发 CMD8: {captured}"
        assert CMD_CALL_AUTHORIZED not in captured, "拒绝路径不得下发 CMD7"
        assert ctrl.result.rejected is True
    finally:
        finish(env)


def test_g4_09_no_reauthorize_no_orders_on_all_anomalies():
    """校验9：上述所有异常均不得重新授权或下单。"""
    # (a) WAL 异常 + 旧 CMD7 零下单（复用崩溃场景1）
    with tempfile.TemporaryDirectory() as d:
        wal = os.path.join(d, "wal.csv")
        env = build_env(make_targets(2), "g4-no-reauth", wal_path=wal)
        ctrl, ea = env["ctrl"], env["ea"]
        try:
            advance_to_grant(env)
            ea.enter_critical_and_request("g4-no-reauth")
            os.remove(wal)
            write_wal(wal + ".tmp", "WAL2|g4-no-reauth|FROZEN|2|2|bad\n")
            ea.simulate_restart("g4-no-reauth")
            tickets = [auth_ticket(ti, ctrl) for ti in ctrl.result.intents]
            # 尝试重新授权 + 下发 CMD7
            ctrl._cw.write(command_type=CMD_CALL_AUTHORIZED, batch_id="g4-no-reauth", tickets=tickets)
            time.sleep(0.15)
            assert ea.orders_placed == 0, "WAL 异常后旧/新 CMD7 都必须零下单"
            assert ctrl.result.two_step_ok is False, "异常路径不得标记授权成功"
        finally:
            finish(env)
    # (b) Worker 拒绝异常 → 未消耗调用权、未授权、未下单
    env = build_env(make_targets(2), "g4-no-reauth2")
    ctrl, ea = env["ctrl"], env["ea"]
    try:
        advance_to_grant(env)
        bad = {"batch_id": "g4-no-reauth2", "ack_type": 11,
               "items": [auth_ticket(ti, ctrl) for ti in ctrl.result.intents][:1]}
        ctrl.result.auth_request = bad
        with pytest.raises(Exception):
            ctrl.authorize_on_request()
        assert ctrl.result.two_step_ok is False
        time.sleep(0.1)
        assert ea.orders_placed == 0
    finally:
        finish(env)


# ============================================================ MQL5 源码铁律
def test_g4_source_mql5_atomic_replace_and_full_checksum():
    """MQL5 v2.30 源码铁律：真正原子替换 + 完整快照 checksum + state 白名单。"""
    src = open(os.path.join(os.path.dirname(__file__), "XCAT_F3_LinkExecutor.mq5"),
               encoding="utf-8").read()
    # PR-1D：版本号随 mq5 升至 2.45, 断言改为 >=2.44
    _ver = src.split('#property version')[1].split('"')[1]
    assert tuple(int(x) for x in _ver.split('.')) >= (2, 44)
    assert "bool   MoveFileExW(string lpExisting, string lpNew, uint dwFlags);" in src
    assert "MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH" in src
    assert "FileIsExist(WAL_FILE) && !FileDelete(WAL_FILE)" not in src
    assert "bool WalStateValid(int st)" in src and "!WalStateValid(st)" in src
    assert "WalChecksum(head + body)" in src and "WalChecksum(body) != chk" not in src
    assert "bool tmpExists  = FileIsExist(WAL_TMP)" in src
    assert "if(!mainExists && !tmpExists) return(0)" in src
