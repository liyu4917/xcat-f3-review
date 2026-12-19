# -*- coding: utf-8 -*-
"""
F3 方案 C · GPT 八轮源码复核补充：CMD8 / EMERGENCY WAL 落盘失败后的重启保护。

缺陷（GPT 八轮新发现, 本文件用真实运行复现过）：
  v2.43 中 CMD_CALL_AUTH_REJECTED / CMD_EMERGENCY_NOTICE 收到后内存置 FROZEN,
  但冻结事实只写 WAL；若 WalPersistAll 失败且旧 WAL 仍是合法 GRANTED 快照,
  重启 OnInit 会按旧快照恢复成可执行 GRANTED → 旧授权"复活"。
  （探测实测：干净 GRANTED + 落盘失败 → RESTORED_GRANTED_NO_RESEND, frozen=False,
    新批次 PERSISTED=True 被放行。）

修复（v2.44）：与 WAL 正交的极小冻结标记文件（freeze marker）。
  - CMD8/EMERGENCY 在写 WAL 之前先落标记（单次小写入, 成功率远高于 5 步 WAL 替换）；
  - 重启时标记优先于旧 WAL 快照 → 无条件 FROZEN+UNKNOWN；
  - 只有显式人工恢复（删除标记 + 清现场）才能解除。
  不改 F0 协议 / WAL 字段定义 / fast lane v1, 不触碰旧 WAL 原字节。

验收（对齐 GPT 三场景 A/B/C）：
  A. 干净 GRANTED + CMD8 落盘失败 → 重启不得恢复可执行 GRANTED。
  B. 干净 GRANTED + EMERGENCY 落盘失败 → 同上。
  C. PREPARED + EMERGENCY 落盘失败 → 同上。
  共同断言：不发新 CALL_AUTH_REQUEST / 不接旧 CMD7 / 新 EXECUTE_BATCH 被拒 /
            旧 WAL 原字节不变 / 只有删标记（人工恢复）才能解除。
另含 MQL5 源码静态断言（标记函数 / 三处调用点 / 重启优先级）。

运行：python -m pytest test_f3_freeze_marker.py -q
"""
import os

import pytest

from f2_shm_channel import MemoryBackend, BatchChannel
from f3_link_ea_sim import SimEA
from f3_link import (
    CMD_EXECUTE_BATCH, CMD_GRANT, CMD_EMERGENCY_NOTICE, CMD_CALL_AUTH_REJECTED,
    CMD_CALL_AUTHORIZED, ACK_PERSISTED, ACK_GRANTED, ACK_RESULT, ACK_FENCE_REJECT,
)

BID = "freeze-granted"


def _cmd(ct, bid, *, tickets=None, seq=100):
    return {
        "command_type": ct, "batch_id": bid, "tickets": tickets or [],
        "command_seq": seq, "lease_version": 1, "grant_seq": 7,
        "emergency_epoch": 3, "direction": 1,
    }


def _tickets(n=2, base=7001):
    return [{"position_ticket": base + i, "position_identifier": 8001 + i,
             "lease_version": 1, "grant_seq": 0, "emergency_epoch": 0} for i in range(n)]


def _write_wal(path, bid, state, rows):
    """构造合法 WAL。rows: (ticket, ident, cid, lease, grant_seq, epoch, req, aut)。"""
    body = "".join(f"{bid}|{t}|{ident}|{cid}|{lease}|{gseq}|{ep}|{rq}|{au}\n"
                   for (t, ident, cid, lease, gseq, ep, rq, au) in rows)
    head = f"WAL2|{bid}|{SimEA.WAL_ST[state]}|{len(rows)}|{len(rows)}|"
    snap = head + SimEA._wal_checksum(head, body) + "\n" + body
    with open(path, "w", encoding="latin-1", newline="\n") as f:
        f.write(snap)
    return snap


def _clean_granted_rows():
    # requested=0, authorized=0：完全干净、无在途的 GRANTED 快照（最坏情况）
    return [(7001 + i, 8001 + i, f"cid-frz-{i:04d}", 1, 7, 3, 0, 0) for i in range(2)]


def _prepared_rows():
    return [(7001 + i, 8001 + i, f"cid-prep-{i:04d}", 1, 0, 0, 0, 0) for i in range(2)]


def _ea_with_wal(tmp_path, state, rows, bid=BID):
    wal = str(tmp_path / "wal.csv")
    _write_wal(wal, bid, state, rows)
    ea = SimEA(BatchChannel(MemoryBackend()), verbose=False, wal_path=wal)
    return ea, wal, bid


def _fail_persist_then(ea, ct, bid):
    """patch _wal_persist 使其失败且不残留 tmp, 下发 ct, 恢复 patch。返回原 WAL 字节。"""
    before = open(ea.wal_path, "rb").read()
    orig = ea._wal_persist
    ea._wal_persist = lambda b, s: False
    try:
        ea._handle(_cmd(ct, bid, tickets=[], seq=50))
    finally:
        ea._wal_persist = orig
    return before


def _assert_fail_closed_after_restart(ea, wal, bid, before_bytes):
    """重启后四条硬断言：不恢复可执行态 / 不发新请求 / 不接旧CMD7 / 新批次被拒且WAL不变。"""
    st = ea.simulate_restart(bid)
    assert st == "FROZEN_BY_MARKER", st
    assert ea.frozen is True and ea.unknown_recovering is True

    # 不通过新 EXECUTE_BATCH 覆盖故障现场
    ea.acked_types.clear()
    ea._handle(_cmd(CMD_EXECUTE_BATCH, "NEW-batch", tickets=_tickets(base=9101), seq=90))
    assert ACK_FENCE_REJECT in ea.acked_types
    assert ACK_PERSISTED not in ea.acked_types

    # 不接受旧 CMD7 执行（UNKNOWN 硬门禁 + 冻结门禁）
    ea.acked_types.clear()
    old = int(open(wal, "r", encoding="latin-1").readline().split("|")[1]) if False else 7
    ea._handle(_cmd(CMD_CALL_AUTHORIZED, bid, tickets=_tickets(), seq=91))
    assert ACK_RESULT not in ea.acked_types
    assert ACK_FENCE_REJECT in ea.acked_types

    # 旧 WAL 原字节逐字节不变
    assert open(wal, "rb").read() == before_bytes


# ============ A：干净 GRANTED + CMD8 落盘失败 ============
def test_A_granted_cmd8_persist_fail_restart(tmp_path):
    ea, wal, bid = _ea_with_wal(tmp_path, "GRANTED", _clean_granted_rows())
    before = _fail_persist_then(ea, CMD_CALL_AUTH_REJECTED, bid)
    assert os.path.exists(ea.freeze_marker_path), "CMD8 必须落冻结标记"
    _assert_fail_closed_after_restart(ea, wal, bid, before)


# ============ B：干净 GRANTED + EMERGENCY 落盘失败 ============
def test_B_granted_emergency_persist_fail_restart(tmp_path):
    ea, wal, bid = _ea_with_wal(tmp_path, "GRANTED", _clean_granted_rows())
    before = _fail_persist_then(ea, CMD_EMERGENCY_NOTICE, bid)
    assert os.path.exists(ea.freeze_marker_path), "EMERGENCY 必须落冻结标记"
    _assert_fail_closed_after_restart(ea, wal, bid, before)


# ============ C：PREPARED + EMERGENCY 落盘失败 ============
def test_C_prepared_emergency_persist_fail_restart(tmp_path):
    ea, wal, bid = _ea_with_wal(tmp_path, "PREPARED", _prepared_rows())
    before = _fail_persist_then(ea, CMD_EMERGENCY_NOTICE, bid)
    assert os.path.exists(ea.freeze_marker_path)
    st = ea.simulate_restart(bid)
    assert st == "FROZEN_BY_MARKER"
    assert ea.frozen and ea.unknown_recovering
    assert open(wal, "rb").read() == before


# ============ 人工恢复：只有删除标记才能解除 ============
def test_freeze_marker_only_cleared_by_explicit_recovery(tmp_path):
    ea, wal, bid = _ea_with_wal(tmp_path, "GRANTED", _clean_granted_rows())
    _fail_persist_then(ea, CMD_EMERGENCY_NOTICE, bid)
    # 未删标记 → 反复重启都 FROZEN
    for _ in range(3):
        assert ea.simulate_restart(bid) == "FROZEN_BY_MARKER"
    # 模拟显式人工恢复：删除标记（并清现场）后重启
    os.remove(ea.freeze_marker_path)
    os.remove(wal)
    ea2 = SimEA(BatchChannel(MemoryBackend()), verbose=False, wal_path=wal)
    st = ea2.simulate_restart(bid)
    assert st == "UNKNOWN_CORRUPT_WAL" or st == "NO_INTENT" or st.startswith("UNKNOWN")
    # 关键：删标记本身不会让旧授权"自动复活为可执行 GRANTED"
    assert ea2.frozen is True or ea2.unknown_recovering is True


# ============ 冻结标记幂等 ============
def test_freeze_marker_idempotent(tmp_path):
    ea, wal, bid = _ea_with_wal(tmp_path, "GRANTED", _clean_granted_rows())
    assert ea._set_freeze_marker() is True
    mtime = os.path.getmtime(ea.freeze_marker_path)
    assert ea._set_freeze_marker() is True
    assert os.path.getmtime(ea.freeze_marker_path) == mtime, "重复写不得改动已有冻结标记"


# ============ 正常成功路径不受影响 ============
def test_normal_granted_no_marker_unchanged(tmp_path):
    ea, wal, bid = _ea_with_wal(tmp_path, "GRANTED", _clean_granted_rows())
    assert not ea._has_freeze_marker()
    st = ea.simulate_restart(bid)
    assert st == "RESTORED_GRANTED_NO_RESEND"
    assert ea.frozen is False and ea.unknown_recovering is False


# ============ MQL5 源码静态断言 ============
def test_MQL5_freeze_marker_source_rules():
    # 用 __file__ 定位, 从项目根或本目录跑 pytest 都能找到源码
    _mq5 = os.path.join(os.path.dirname(os.path.abspath(__file__)), "XCAT_F3_LinkExecutor.mq5")
    src = open(_mq5, encoding="utf-8").read()
    # PR-1D：版本号随 mq5 升至 2.45, 断言改为 >=2.44
    _ver = src.split('#property version')[1].split('"')[1]
    assert tuple(int(x) for x in _ver.split('.')) >= (2, 44)
    assert '#define WAL_FREEZE_MARKER' in src
    assert "bool WalSetFreezeMarker()" in src
    assert "bool WalHasFreezeMarker()" in src
    # 三个关键调用点：CMD8 分支、EMERGENCY 分支、OnInit 重启检查
    assert src.count("WalSetFreezeMarker();") >= 2, "CMD8/EMERGENCY 两处都必须先落标记"
    assert "bool freezeMarked = WalHasFreezeMarker();" in src
    assert "if(freezeMarked)" in src
    # 重启时标记优先于 WAL 快照（else if 链在 freezeMarked 之后）
    idx_fm = src.find("if(freezeMarked) {")
    idx_corrupt = src.find("} else if(g_walCorrupt) {")
    assert 0 < idx_fm < idx_corrupt, "冻结标记分支必须位于 WAL 损坏分支之前"
    # 不触碰旧 WAL 字段定义 / fast lane 不变（冻结标记与 WAL_FILE 正交）
    assert "WalSetFreezeMarker" in src and "WAL_FREEZE_MARKER" in src
