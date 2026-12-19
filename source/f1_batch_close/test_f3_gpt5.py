# -*- coding: utf-8 -*-
"""
F3 方案 C · GPT 第五轮（基线公开仓库 main @ c1e64e0，交付 commit @ 2e3b7db）整改验收

对应 GPT 第五轮的 2 P1 + 2 P2：
  P1-1 Worker 异常处理覆盖所有入口（req is None / 类型 / batch_id / 身份识别全在 try 内）；
       CMD8 写入失败留明确故障状态；无法识别身份落实真实 worker 冻结硬门禁。
  P1-2 MQL5 WAL 数字字段严格解析（拒绝 1x/空/负数/溢出/前导零/非法字符）；
       checksum 用原始规范字段文本；任一异常整批 UNKNOWN/FROZEN。
  P2-1 SimEA 与 MQL5 WAL 格式同构（整数 state + FNV checksum + 严格数字解析）。
  P2-2 新增数字字段篡改、Worker 异常入口测试；验证零 CMD7/零重授权/零下单。

证据分层：
  - Worker 异常/冻结：直接驱动真实 BatchLinkController（f3_link.py）。
  - WAL 严格数字解析：驱动 SimEA._wal_validate（与 MQL5 WalValidateFile 逐字节同构）。
  - MQL5 原生解析 API（WalParseUInt/Int/Small）以源码断言覆盖。
  - 真机 MQL5 EA + MoveFileExW 原子替换八场景仍需单独执行（f3_wal_restart_mt5.md），本文件不冒充。

运行：python -m pytest test_f3_gpt5.py -q
"""
import os
import threading
import time

import pytest

from f1_db import Database, Repo
from f1_handoff import new_uuid
from f2_shm_channel import MemoryBackend, BatchChannel, ShmError
from f3_link import (
    BatchLinkController, CMD_CALL_AUTHORIZED, CMD_CALL_AUTH_REJECTED, AckMismatch, LinkError,
)
from f3_link_ea_sim import SimEA

TID = "TERM-GPT5"


def make_targets(n, *, base_ticket=5101, base_ident=10101):
    return [{
        "ticket": base_ticket + i, "identifier": base_ident + i,
        "mapping_id": 400 + i, "symbol": "ETHUSD", "side": "SELL",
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
    ea.auto_request = False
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
    ctrl = env["ctrl"]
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


def write_wal(path, content):
    with open(path, "w", encoding="latin-1", newline="\n") as f:
        f.write(content)


def make_wal(batch_id, state_str, rows, *, head_override=None, row_overrides=None):
    """构造 v2.30 同构 WAL；可对头部/数据行做原始文本覆盖以注入畸形字段。"""
    code = SimEA.WAL_ST[state_str]
    body_rows = []
    for idx, (t, ident, cid, lease, gseq, ep, rq, au) in enumerate(rows):
        line = f"{batch_id}|{t}|{ident}|{cid}|{lease}|{gseq}|{ep}|{rq}|{au}"
        if row_overrides and idx in row_overrides:
            line = row_overrides[idx]
        body_rows.append(line)
    body = "".join(line + "\n" for line in body_rows)
    if head_override is not None:
        head = head_override
    else:
        head = f"WAL2|{batch_id}|{code}|{len(rows)}|{len(rows)}|"
    return head + SimEA._wal_checksum(head, body) + "\n" + body


def good_rows(n=2, base=6101):
    return [(base + i, 9101 + i, f"cid-valid-{i:04d}", 1, 1, 1, 1, 0) for i in range(n)]


# ============================================================ P1-1 Worker 异常入口全覆盖
@pytest.mark.parametrize("mode", ["none", "not_dict", "missing_batch", "items_wrong_type",
                                   "items_empty", "missing_ticket", "duplicate_ticket", "count_mismatch"])
def test_g5_worker_all_exception_entries_closed(mode):
    """P1-1：请求对象缺失/类型错/缺 batch_id/items 异常 → 明确归宿（CMD8 或 worker 冻结）。"""
    env = build_env(make_targets(2), f"g5-entry-{mode}")
    ctrl, ea = env["ctrl"], env["ea"]
    try:
        advance_to_grant(env)
        good = {"batch_id": f"g5-entry-{mode}", "ack_type": 11,
                "items": [auth_ticket(ti, ctrl) for ti in ctrl.result.intents]}
        if mode == "none":
            req = None
        elif mode == "not_dict":
            req = "not-a-dict"
        elif mode == "missing_batch":
            req = dict(good); req.pop("batch_id")
        elif mode == "items_wrong_type":
            req = dict(good); req["items"] = "not-a-list"
        elif mode == "items_empty":
            req = dict(good); req["items"] = []
        elif mode == "missing_ticket":
            items = [dict(it) for it in good["items"]]
            items[0].pop("position_ticket")
            req = dict(good); req["items"] = items
        elif mode == "duplicate_ticket":
            items = [dict(it) for it in good["items"]]
            items[1]["position_ticket"] = items[0]["position_ticket"]
            req = dict(good); req["items"] = items
        else:
            req = dict(good); req["items"] = good["items"][:1]

        captured = []
        orig_write = ctrl._cw.write

        def spy(**kw):
            captured.append(kw.get("command_type"))
            return orig_write(**kw)

        ctrl._cw.write = spy
        ctrl.result.auth_request = req
        with pytest.raises(Exception):
            ctrl.authorize_on_request()

        # 能确认本批 → 必须下发 CMD8；不能确认身份 → 必须真实 worker 冻结
        identifiable = isinstance(req, dict) and req.get("batch_id") == f"g5-entry-{mode}"
        if identifiable:
            assert CMD_CALL_AUTH_REJECTED in captured, f"{mode} 本批异常必须下发 CMD8"
        assert CMD_CALL_AUTHORIZED not in captured, f"{mode} 任何异常都不得下发 CMD7"
        assert ctrl.result.two_step_ok is False, f"{mode} 异常路径不得标记授权成功"
        # 异常后必须留下明确拒绝或冻结状态（不静默悬空）
        assert ctrl.result.rejected is True or ctrl.result.worker_frozen is True, \
            f"{mode} 异常后必须有明确拒绝/冻结状态"
        if not identifiable:
            assert ctrl.result.worker_frozen is True, f"{mode} 无法识别身份必须真实冻结"
            assert ctrl.result.reject_reason, f"{mode} 冻结必须记录原因"
        time.sleep(0.1)
        assert ea.orders_placed == 0
    finally:
        finish(env)


def test_g5_worker_freeze_is_real_hard_gate():
    """P1-2：worker 冻结是真实硬门禁——冻结后再次授权/下发全部被拒，不能继续处理。"""
    env = build_env(make_targets(2), "g5-freeze-gate")
    ctrl = env["ctrl"]
    try:
        advance_to_grant(env)
        bad = dict(ctrl.result.auth_request) if ctrl.result.auth_request else {
            "batch_id": "other-batch", "ack_type": 11, "items": []}
        bad["batch_id"] = "other-batch"  # 无法识别身份 → 冻结
        ctrl.result.auth_request = bad
        with pytest.raises(Exception):
            ctrl.authorize_on_request()
        assert ctrl.result.worker_frozen is True
        assert ctrl._worker_frozen is True
        # 冻结后：重复裁决入口 + 下发授权入口必须全部 fail-closed
        with pytest.raises(LinkError):
            ctrl.authorize_on_request()
        with pytest.raises(LinkError):
            ctrl.authorize_and_get_result()
    finally:
        finish(env)


def test_g5_cmd8_write_failure_records_fault_and_freezes():
    """P1-1：CMD8 写入失败 → cmd_write_failed 故障状态 + worker 冻结，不静默退出。"""
    env = build_env(make_targets(2), "g5-cmd8-fail")
    ctrl = env["ctrl"]
    try:
        advance_to_grant(env)
        good = {"batch_id": "g5-cmd8-fail", "ack_type": 11,
                "items": [auth_ticket(ti, ctrl) for ti in ctrl.result.intents][:1]}  # 票数不符→本批拒绝

        def boom(**kw):
            if kw.get("command_type") == CMD_CALL_AUTH_REJECTED:
                raise ShmError("simulated CMD8 write failure")
            raise AssertionError("只应尝试写 CMD8")

        ctrl._cw.write = boom
        ctrl.result.auth_request = good
        with pytest.raises(Exception):
            ctrl.authorize_on_request()
        assert ctrl.result.cmd_write_failed is True
        assert ctrl.result.cmd_write_error and "simulated CMD8 write failure" in ctrl.result.cmd_write_error
        assert ctrl.result.worker_frozen is True
        assert ctrl.result.two_step_ok is False
    finally:
        finish(env)


# ============================================================ P1-2 WAL 数字字段严格解析
@pytest.mark.parametrize("mode", [
    "state_1x", "state_empty", "state_negative", "state_overflow", "state_leading_zero",
    "expected_1x", "count_negative", "checksum_1x", "checksum_empty",
    "ticket_1x", "ticket_negative", "ticket_empty", "ident_1x",
    "req_1x", "req_negative", "aut_overflow", "tick_noncanonical_leading_zero",
])
def test_g5_wal_strict_numeric_fields(mode):
    """P1-2：数字字段填 1x/空/负数/溢出/前导零/非法字符 → _wal_validate 必须拒绝（整批 UNKNOWN）。"""
    from pathlib import Path
    import tempfile
    rows = good_rows(1)
    head_override = None
    row_overrides = None

    def set_head_field(field_idx, value):
        nonlocal head_override
        parts = [f"WAL2", "g5-num", "1", "1", "1", "PLACEHOLDER"]
        parts[field_idx] = value
        h = "|".join(parts) + "|"
        # checksum 基于畸形头重算，确保测试针对"字段格式"而非 checksum 不匹配
        body = f"g5-num|{rows[0][0]}|{rows[0][1]}|{rows[0][2]}|{rows[0][3]}|{rows[0][4]}|{rows[0][5]}|{rows[0][6]}|{rows[0][7]}\n"
        return h + SimEA._wal_checksum(h, body) + "\n" + body

    content = None
    if mode == "state_1x":
        content = set_head_field(2, "1x")
    elif mode == "state_empty":
        content = set_head_field(2, "")
    elif mode == "state_negative":
        content = set_head_field(2, "-1")
    elif mode == "state_overflow":
        content = set_head_field(2, "999999999999999999999999")
    elif mode == "state_leading_zero":
        content = set_head_field(2, "01")
    elif mode == "expected_1x":
        content = set_head_field(3, "1x")
    elif mode == "count_negative":
        content = set_head_field(4, "-1")
    elif mode == "checksum_1x":
        content = make_wal("g5-num", "GRANTED", rows)
        lines = content.splitlines()
        lines[0] = lines[0].rsplit("|", 1)[0] + "|1x"
        content = "\n".join(lines) + "\n"
    elif mode == "checksum_empty":
        content = make_wal("g5-num", "GRANTED", rows)
        lines = content.splitlines()
        lines[0] = lines[0].rsplit("|", 1)[0] + "|"
        content = "\n".join(lines) + "\n"
    else:
        # 逐票字段畸形：重算 checksum 以隔离字段格式校验
        t, ident, cid, lease, gseq, ep, rq, au = rows[0]
        vals = [t, ident, cid, lease, gseq, ep, rq, au]
        if mode == "ticket_1x":
            vals[0] = "6101x"
        elif mode == "ticket_negative":
            vals[0] = "-6101"
        elif mode == "ticket_empty":
            vals[0] = ""
        elif mode == "ident_1x":
            vals[1] = "9101x"
        elif mode == "req_1x":
            vals[6] = "1x"
        elif mode == "req_negative":
            vals[6] = "-1"
        elif mode == "aut_overflow":
            vals[7] = "999999999999999999999999"
        elif mode == "tick_noncanonical_leading_zero":
            vals[0] = "06101"
        line = f"g5-num|{vals[0]}|{vals[1]}|{vals[2]}|{vals[3]}|{vals[4]}|{vals[5]}|{vals[6]}|{vals[7]}"
        body = line + "\n"
        head = "WAL2|g5-num|1|1|1|"
        content = head + SimEA._wal_checksum(head, body) + "\n" + body

    with tempfile.TemporaryDirectory() as d:
        wal = os.path.join(d, "wal.csv")
        write_wal(wal, content)
        ea = SimEA(BatchChannel(MemoryBackend()), wal_path=wal)
        assert ea._wal_validate(wal, "g5-num") is None, f"{mode} 非规范数字字段必须被拒绝"
        assert ea.simulate_restart("g5-num") == "UNKNOWN_CORRUPT_WAL", f"{mode} 必须整批 UNKNOWN"


def test_g5_wal_valid_canonical_accepted():
    """P1-2 对照：规范数字字段的合法 WAL 必须被接受（避免严格解析误伤正常路径）。"""
    import tempfile
    with tempfile.TemporaryDirectory() as d:
        wal = os.path.join(d, "wal.csv")
        write_wal(wal, make_wal("g5-ok", "GRANTED", good_rows(2)))
        ea = SimEA(BatchChannel(MemoryBackend()), wal_path=wal)
        loaded = ea._wal_validate(wal, "g5-ok")
        assert loaded is not None
        assert loaded[0] == "GRANTED" and len(loaded[1]) == 2


# ============================================================ P2-1 格式同构（整数 state + FNV）
def test_g5_simea_wal_format_isomorphic_with_mql5():
    """P2-1：SimEA 磁盘 WAL 必须是整数 state + FNV checksum，与 MQL5 逐字节同构。"""
    import tempfile
    with tempfile.TemporaryDirectory() as d:
        wal = os.path.join(d, "wal.csv")
        env = build_env(make_targets(2), "g5-iso", wal_path=wal)
        try:
            advance_to_grant(env)
            env["ea"].enter_critical_and_request("g5-iso")
            content = open(wal, encoding="latin-1").read()
            header = content.splitlines()[0].split("|")
            assert header[0] == "WAL2"
            assert header[2].isdigit(), f"state 必须是整数, 实际 {header[2]!r}"
            assert str(SimEA.WAL_ST["GRANTED"]) == header[2], "临界点请求后 state 应为 GRANTED 的整数编码"
            # checksum 必须是 FNV 十进制（可含负号），而非 16 位 hex
            chk = header[5]
            assert not all(c in "0123456789abcdef" for c in chk) or chk.lstrip("-").isdigit(), \
                f"checksum 应为十进制整数, 实际 {chk!r}"
        finally:
            finish(env)


def test_g5_simea_fnv_matches_mql5_reference():
    """P2-1：SimEA._wal_checksum 与独立 FNV-1a 参考实现一致（验证算法同构非字符串断言）。"""
    def ref(head, body):
        h = 0xCBF29CE484222325
        for b in (head + body).encode("latin-1"):
            h = ((h ^ b) * 0x100000001B3) & 0xFFFFFFFFFFFFFFFF
        if h > 0x7FFFFFFFFFFFFFFF:
            h -= 0x10000000000000000
        return str(h)
    for head, body in [
        ("WAL2|b|1|1|1|", "b|1|9|c|1|1|1|1|0\n"),
        ("WAL2|xyz|5|3|3|", "xyz|1|2|cid|3|4|5|0|1\nxyz|2|3|cid|3|4|5|1|0\n"),
    ]:
        assert SimEA._wal_checksum(head, body) == ref(head, body)


# ============================================================ 异常零重授权零下单
def test_g5_all_anomalies_no_cmd7_no_reauthorize_no_orders():
    """P2-2：所有异常均不产生 CMD7、不重新消耗调用权、不下单。"""
    env = build_env(make_targets(2), "g5-zero")
    ctrl, ea = env["ctrl"], env["ea"]
    try:
        advance_to_grant(env)
        captured = []
        orig_write = ctrl._cw.write

        def spy(**kw):
            captured.append(kw.get("command_type"))
            return orig_write(**kw)

        ctrl._cw.write = spy
        bad = {"batch_id": "g5-zero", "ack_type": 11,
               "items": [auth_ticket(ti, ctrl) for ti in ctrl.result.intents]}
        bad["items"][0]["grant_seq"] = 999  # 逐票字段不符 → 拒绝
        ctrl.result.auth_request = bad
        with pytest.raises(Exception):
            ctrl.authorize_on_request()
        assert CMD_CALL_AUTHORIZED not in captured
        assert CMD_CALL_AUTH_REJECTED in captured
        assert ctrl.result.two_step_ok is False
        assert ctrl.result.worker_frozen is False  # 本批可识别 → CMD8 路径，非冻结路径
        time.sleep(0.1)
        assert ea.orders_placed == 0
    finally:
        finish(env)


# ============================================================ MQL5 源码铁律
def test_g5_mql5_strict_numeric_source_rules():
    """P1-2 + P2：MQL5 v2.30 源码铁律——严格数字解析 + 整数 state + 原始字段 checksum。"""
    src = open(os.path.join(os.path.dirname(__file__), "XCAT_F3_LinkExecutor.mq5"),
               encoding="utf-8").read()
    # PR-1D：版本号随 mq5 升至 2.45, 断言改为 >=2.44
    _ver = src.split('#property version')[1].split('"')[1]
    assert tuple(int(x) for x in _ver.split('.')) >= (2, 44)
    assert "bool WalParseUInt(string s, ulong &out)" in src
    assert "bool WalParseInt(string s, long &out)" in src
    assert "bool WalParseSmall(string s, int maxVal, int &out)" in src
    # 不得再有裸 StringToInteger 解析 WAL 字段
    assert "StringToInteger(hf[" not in src and "StringToInteger(f[" not in src
    # checksum 用原始字段文本重组头部
    assert 'string head = "WAL2|" + hf[1] + "|" + hf[2] + "|" + hf[3] + "|" + hf[4] + "|"' in src
    # state 整数编码
    assert "#define WAL_ST_GRANTED" in src and "#define WAL_ST_SUBMITTED" in src


# ============================================================ GPT六轮 P2：W1~W10 异常行整批拒绝
# 缺陷背景：MQL5 WalValidateFile 旧代码 `if(StringLen(line) < 8) continue;` 会跳过短行
# 且不纳入 checksum body；在合法 WAL 末尾追加短垃圾行仍可能通过校验。本组专门验证：
# 任何空行/短行/字段数≠9/尾部垃圾行都导致整批拒绝，SimEA 与 MQL5 规则一致。

def _wal_path_for(tmp_path, name="w6.wal"):
    return str(tmp_path / name)


def _new_simea(wal):
    """构造一个仅用于 WAL 解析测试的 SimEA 实例（channel 不需要实际运转）。"""
    return SimEA(BatchChannel(MemoryBackend()), verbose=False, wal_path=wal)


def _wal_rejected(wal, batch_id):
    return _new_simea(wal)._wal_validate(wal, batch_id) is None


def test_g6_w1_valid_wal_accepted(tmp_path):
    """W1：完全合法的 WAL 必须接受（防止过度拒绝把正常恢复也挡掉）。"""
    wal = _wal_path_for(tmp_path, "w1.wal")
    write_wal(wal, make_wal("g6-w1", "GRANTED", good_rows(2)))
    ea = _new_simea(wal)
    st = ea.simulate_restart("g6-w1")
    assert st != "UNKNOWN_CORRUPT_WAL", st
    loaded = ea._wal_load("g6-w1")
    assert loaded is not None and loaded[0] == "GRANTED" and len(loaded[1]) == 2


def test_g6_w2_empty_line_in_middle_rejected(tmp_path):
    """W2：WAL 中间出现空行 → 整批拒绝。"""
    wal = _wal_path_for(tmp_path, "w2.wal")
    good = make_wal("g6-w2", "GRANTED", good_rows(2))
    lines = good.splitlines()
    lines.insert(1, "")  # 中间插入空行
    write_wal(wal, "\n".join(lines) + "\n")
    assert _new_simea(wal)._wal_validate(wal, "g6-w2") is None


def test_g6_w3_short_line_in_middle_rejected(tmp_path):
    """W3：WAL 中间出现短行 → 整批拒绝（不再跳过）。"""
    wal = _wal_path_for(tmp_path, "w3.wal")
    lines = make_wal("g6-w2", "GRANTED", good_rows(2)).splitlines()
    lines.insert(1, "x")  # 1 字节短行
    write_wal(wal, "\n".join(lines) + "\n")
    assert _new_simea(wal)._wal_validate(wal, "g6-w2") is None


def test_g6_w4_less_than_nine_fields_rejected(tmp_path):
    """W4：少于 9 字段 → 整批拒绝。"""
    wal = _wal_path_for(tmp_path, "w4.wal")
    good = make_wal("g6-w4", "GRANTED", good_rows(2))
    lines = good.splitlines()
    # 保留合法 checksum（覆盖原始两行），把其中一行字段删到 8 个 → 字段数校验层必须拒绝
    broken = "|".join(lines[1].split("|")[:8])
    lines[1] = broken
    write_wal(wal, "\n".join(lines) + "\n")
    assert _new_simea(wal)._wal_validate(wal, "g6-w4") is None


def test_g6_w5_more_than_nine_fields_rejected(tmp_path):
    """W5：多于 9 字段 → 整批拒绝。"""
    wal = _wal_path_for(tmp_path, "w5.wal")
    lines = make_wal("g6-w5", "GRANTED", good_rows(2)).splitlines()
    lines[1] = lines[1] + "|extra"
    write_wal(wal, "\n".join(lines) + "\n")
    assert _new_simea(wal)._wal_validate(wal, "g6-w5") is None


def test_g6_w6_valid_wal_append_short_garbage_rejected(tmp_path):
    """W6（本次核心缺陷）：合法 WAL 末尾追加短垃圾行 x → 必须拒绝，不得跳过恢复。"""
    wal = _wal_path_for(tmp_path, "w6.wal")
    good = make_wal("g6-w6", "GRANTED", good_rows(2))
    write_wal(wal, good + "x\n")  # 保留合法 checksum + 合法两行，末尾追加 'x'
    # 逐行校验必须拒绝（SimEA 的 splitlines 会把它当一条非 9 字段记录）
    assert _new_simea(wal)._wal_validate(wal, "g6-w6") is None
    # 端到端重启也必须进入 UNKNOWN/FROZEN，不得恢复 GRANTED
    ea = _new_simea(wal)
    st = ea.simulate_restart("g6-w6")
    assert st == "UNKNOWN_CORRUPT_WAL", st
    assert ea.unknown_recovering is True and ea.frozen is True


def test_g6_w7_valid_wal_append_empty_line_rejected(tmp_path):
    """W7：合法 WAL 末尾追加空行 → 整批拒绝。"""
    wal = _wal_path_for(tmp_path, "w7.wal")
    good = make_wal("g6-w7", "GRANTED", good_rows(2))
    write_wal(wal, good + "\n")
    assert _new_simea(wal)._wal_validate(wal, "g6-w7") is None


def test_g6_w8_valid_wal_append_illegal_numeric_rejected(tmp_path):
    """W8：合法 WAL 末尾追加一条含非法数字的记录 → 整批拒绝。"""
    wal = _wal_path_for(tmp_path, "w8.wal")
    lines = make_wal("g6-w8", "GRANTED", good_rows(2)).splitlines()
    bad = lines[1].replace("|6101|", "|61x1|", 1)
    lines.append(bad)
    write_wal(wal, "\n".join(lines) + "\n")
    assert _new_simea(wal)._wal_validate(wal, "g6-w8") is None


def test_g6_w9_modified_header_rejected(tmp_path):
    """W9：修改 header（batch/state/expected/count）但不动 checksum → 拒绝。"""
    wal = _wal_path_for(tmp_path, "w9.wal")
    good = make_wal("g6-w9", "GRANTED", good_rows(2))
    lines = good.splitlines()
    lines[0] = lines[0].replace("|1|2|2|", "|5|2|2|", 1)  # state GRANTED(1) → SUBMITTED(5)
    write_wal(wal, "\n".join(lines) + "\n")
    assert _new_simea(wal)._wal_validate(wal, "g6-w9") is None


def test_g6_w10_modified_record_without_checksum_rejected(tmp_path):
    """W10：修改记录内容但不更新 checksum → 拒绝。"""
    wal = _wal_path_for(tmp_path, "w10.wal")
    lines = make_wal("g6-w10", "GRANTED", good_rows(2)).splitlines()
    lines[1] = lines[1].replace("9101", "9999", 1)  # identifier 篡改
    write_wal(wal, "\n".join(lines) + "\n")
    assert _new_simea(wal)._wal_validate(wal, "g6-w10") is None


def test_g6_mql5_no_short_line_skip_and_wal_validate_record():
    """MQL5 源码铁律（v2.41）：删除短行 skip；每条数据行必须走 WalValidateRecord。"""
    src = open(os.path.join(os.path.dirname(__file__), "XCAT_F3_LinkExecutor.mq5"),
               encoding="utf-8").read()
    # PR-1D：版本号随 mq5 升至 2.45, 断言改为 >=2.44
    _ver = src.split('#property version')[1].split('"')[1]
    assert tuple(int(x) for x in _ver.split('.')) >= (2, 44)
    # 旧的短行跳过逻辑必须删除
    assert "if(StringLen(line) < 8) continue;" not in src
    # 新增独立单行校验函数
    assert "bool WalValidateRecord(const string line, const string batch, string &f[])" in src
    assert "if(StringLen(line) == 0) return(false);" in src
    assert "if(cnt != 9) return(false);" in src
    # 校验循环中每条实际读取行都调用 WalValidateRecord，失败即整批返回 false
    assert "if(!WalValidateRecord(line, hf[1], f)) { FileClose(fh); return(false); }" in src
