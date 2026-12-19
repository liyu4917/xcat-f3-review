# -*- coding: utf-8 -*-
"""
F3 方案 C · GPT 七轮 P0（用户裁决 2026-12-12）FROZEN 持久化安全边界回归验收

缺陷背景（真机场景 B 实测发现）：
  场景 B（WAL 尾部追加短垃圾行 x）重启 → EA 正确进入 FROZEN+UNKNOWN（零下单 ✓），
  但随后 dry-run 的 EXECUTE_BATCH 被接受、g_recoveryUnknown 被清、损坏 WAL 被新批次覆盖。
  用户裁决：FROZEN 不只是禁止 OrderSendAsync，还必须禁止新批次初始化、WAL 重建/覆盖、
  状态重置；损坏 WAL 原字节必须保护，只能经显式人工恢复流程解除。

本文件验证 SimEA 与 MQL5 同构的 FrozenGateReject 门禁：
  A 正常状态允许合法 EXECUTE_BATCH
  B FROZEN 收到 EXECUTE_BATCH 必须拒绝
  C 拒绝后原 WAL 文件逐字节不变
  D 拒绝后原 batch_id 不变（不新建意图、不改本地身份）
  E 拒绝后状态仍为 FROZEN
  F 重启后仍保持冻结（不能通过新批次绕过）
  G CMD/WAL/状态恢复过程不能间接绕过（REVOKE/GRANT/EMERGENCY 重复/CALL_AUTH 全部被挡）
另含 MQL5 源码静态断言（门禁位置、条件、不可达分支）。

运行：python -m pytest test_f3_frozen_gate.py -q
"""
import os

import pytest

from f2_shm_channel import MemoryBackend, BatchChannel
from f3_link_ea_sim import SimEA
from f3_link import CMD_EXECUTE_BATCH, CMD_GRANT, CMD_REVOKE, CMD_EMERGENCY_NOTICE, CMD_CALL_AUTHORIZED


def _cmd(ct, batch_id, *, tickets=None, seq=100):
    return {
        "command_type": ct,
        "batch_id": batch_id,
        "tickets": tickets or [],
        "command_seq": seq,
        "lease_version": 1,
        "grant_seq": 1,
        "emergency_epoch": 0,
        "direction": 1,
    }


def _tickets(n=2, base=7001):
    return [{
        "position_ticket": base + i,
        "position_identifier": 8001 + i,
        "lease_version": 1,
        "grant_seq": 0,
        "emergency_epoch": 0,
    } for i in range(n)]


def _wal_bytes(path):
    with open(path, "rb") as f:
        return f.read()


def _make_corrupt_wal(path, batch_id, rows):
    """构造合法 WAL 后追加短垃圾行 x（等价真机场景 B 的破坏）。"""
    code = SimEA.WAL_ST["SUBMITTED"]
    body = "".join(f"{batch_id}|{t}|{ident}|{cid}|{lease}|{gseq}|{ep}|{rq}|{au}\n"
                   for (t, ident, cid, lease, gseq, ep, rq, au) in rows)
    head = f"WAL2|{batch_id}|{code}|{len(rows)}|{len(rows)}|"
    snap = head + SimEA._wal_checksum(head, body) + "\n" + body
    with open(path, "w", encoding="latin-1", newline="\n") as f:
        f.write(snap + "x\n")
    return path


def _rows(n=2, base=7001):
    return [(base + i, 8001 + i, f"cid-sceneB-{i:04d}", 1, 1, 0, 1, 1) for i in range(n)]


def _frozen_ea_from_corrupt(tmp_path, batch_id="frozen-batch"):
    wal = str(tmp_path / "frozen.wal")
    _make_corrupt_wal(wal, batch_id, _rows())
    ea = SimEA(BatchChannel(MemoryBackend()), verbose=False, wal_path=wal)
    st = ea.simulate_restart(batch_id)
    assert st == "UNKNOWN_CORRUPT_WAL", st
    assert ea.frozen is True
    assert ea.unknown_recovering is True
    return ea, wal, batch_id


# ============ A 正常状态允许合法 EXECUTE_BATCH ============
def test_A_normal_execute_batch_allowed():
    ea = SimEA(BatchChannel(MemoryBackend()), verbose=False, wal_path=None)
    assert ea.frozen is False
    ea._handle(_cmd(CMD_EXECUTE_BATCH, "normal-batch", tickets=_tickets()))
    assert ea.frozen is False, "正常态不应被冻结门禁误伤"
    assert any(k[0] == "normal-batch" for k in ea.intents), "正常 EXECUTE_BATCH 应创建意图"


# ============ B FROZEN 收到 EXECUTE_BATCH 必须拒绝 ============
def test_B_frozen_rejects_execute_batch(tmp_path):
    ea, wal, old_batch = _frozen_ea_from_corrupt(tmp_path)
    ea.acked_types.clear()
    new_cmd = _cmd(CMD_EXECUTE_BATCH, "new-batch", tickets=_tickets(base=7101), seq=200)
    ea._handle(new_cmd)
    # 门禁只回 ACK_FENCE_REJECT(8)，绝不回 ACK_PERSISTED(2)
    from f3_link import ACK_FENCE_REJECT, ACK_PERSISTED
    assert ACK_FENCE_REJECT in ea.acked_types
    assert ACK_PERSISTED not in ea.acked_types


# ============ C 拒绝后原 WAL 逐字节不变 ============
def test_C_wal_bytes_unchanged_after_reject(tmp_path):
    ea, wal, old_batch = _frozen_ea_from_corrupt(tmp_path)
    before = _wal_bytes(wal)
    ea._handle(_cmd(CMD_EXECUTE_BATCH, "new-batch", tickets=_tickets(base=7101), seq=201))
    ea._handle(_cmd(CMD_GRANT, "new-batch", tickets=_tickets(base=7101), seq=202))
    ea._handle(_cmd(CMD_REVOKE, "new-batch", seq=203))
    after = _wal_bytes(wal)
    assert after == before, "FROZEN 下任何命令都不得改动损坏 WAL 原字节"
    assert not os.path.exists(wal + ".tmp"), "不得残留/清理产生 TMP"


# ============ D 拒绝后原 batch_id / 本地身份不变 ============
def test_D_batch_id_and_identity_unchanged(tmp_path):
    ea, wal, old_batch = _frozen_ea_from_corrupt(tmp_path)
    old_intents = dict(ea.intents)
    old_ident = {k: dict(v) for k, v in ea.intent_identity.items()}
    ea._handle(_cmd(CMD_EXECUTE_BATCH, "new-batch", tickets=_tickets(base=7201), seq=210))
    assert ea.intents == old_intents, "不得新建任何意图"
    assert ea.intent_identity == old_ident, "不得改写本地逐票身份"
    assert all(k[0] == old_batch for k in ea.intents)


# ============ E 拒绝后状态仍为 FROZEN ============
def test_E_state_still_frozen(tmp_path):
    ea, wal, old_batch = _frozen_ea_from_corrupt(tmp_path)
    ea._handle(_cmd(CMD_EXECUTE_BATCH, "new-batch", tickets=_tickets(base=7301), seq=220))
    assert ea.frozen is True
    assert ea.unknown_recovering is True


# ============ F 重启后仍冻结，不能通过新批次绕过 ============
def test_F_restart_still_frozen_no_bypass(tmp_path):
    ea, wal, old_batch = _frozen_ea_from_corrupt(tmp_path)
    before = _wal_bytes(wal)
    # 尝试一轮"新批次"命令后再模拟重启
    for i, ct in enumerate([CMD_EXECUTE_BATCH, CMD_GRANT, CMD_REVOKE]):
        ea._handle(_cmd(ct, "new-batch", tickets=_tickets(base=7401), seq=300 + i))
    st2 = ea.simulate_restart(old_batch)
    assert st2 == "UNKNOWN_CORRUPT_WAL", "损坏 WAL 未被覆盖 → 重启仍应判损坏"
    assert ea.frozen is True and ea.unknown_recovering is True
    assert _wal_bytes(wal) == before


# ============ G CMD/WAL/恢复过程不能间接绕过（全命令口径） ============
@pytest.mark.parametrize("ct", [
    CMD_EXECUTE_BATCH, CMD_GRANT, CMD_REVOKE, CMD_EMERGENCY_NOTICE, CMD_CALL_AUTHORIZED,
])
def test_G_no_command_can_bypass_frozen(tmp_path, ct):
    ea, wal, old_batch = _frozen_ea_from_corrupt(tmp_path)
    before = _wal_bytes(wal)
    old_intents = dict(ea.intents)
    old_orders = ea.orders_placed
    ea._handle(_cmd(ct, old_batch, tickets=_tickets(base=7501), seq=400 + ct))
    assert _wal_bytes(wal) == before, f"cmd={ct} 不得写 WAL"
    assert ea.intents == old_intents, f"cmd={ct} 不得重建/清意图"
    assert ea.orders_placed == old_orders, f"cmd={ct} 不得下单"
    assert ea.frozen is True, f"cmd={ct} 不得解除 FROZEN"


def test_G2_emergency_repeat_does_not_rewrite_wal(tmp_path):
    """FROZEN 下 EMERGENCY 重复到达也不得重写 WAL（旧代码缺陷：EMERGENCY 在 frozen 检查前）。"""
    ea, wal, old_batch = _frozen_ea_from_corrupt(tmp_path)
    before = _wal_bytes(wal)
    ea._handle(_cmd(CMD_EMERGENCY_NOTICE, old_batch, seq=500))
    assert _wal_bytes(wal) == before, "FROZEN 下 EMERGENCY 重复不得覆盖损坏 WAL"


# ============ MQL5 源码静态断言（与 SimEA 同构） ============
def _mql5_src():
    here = os.path.dirname(os.path.abspath(__file__))
    with open(os.path.join(here, "XCAT_F3_LinkExecutor.mq5"), encoding="utf-8") as f:
        return f.read()


def _make_clean_submitted_wal(path, batch_id, n=3):
    """构造"WAL 完好但处于 SUBMITTED 未对账"快照（场景 A：重启后 UNKNOWN，非损坏）。"""
    rows = []
    for i in range(n):
        tk, ident = 7001 + i, 8001 + i
        cid = f"cid-submitted-{i:04d}"
        rows.append((tk, ident, cid, 1, 1, 0, 1, 1))  # authorized=1 → 重启判 SUBMITTED+UNKNOWN
    code = SimEA.WAL_ST["SUBMITTED"]
    body = "".join(f"{batch_id}|{t}|{ident}|{cid}|{lease}|{gseq}|{ep}|{rq}|{au}\n"
                   for (t, ident, cid, lease, gseq, ep, rq, au) in rows)
    head = f"WAL2|{batch_id}|{code}|{len(rows)}|{len(rows)}|"
    snap = head + SimEA._wal_checksum(head, body) + "\n" + body
    with open(path, "w", encoding="latin-1", newline="\n") as f:
        f.write(snap)
    return path


def _submitted_unknown_ea(tmp_path, batch_id="submitted-batch"):
    """重启进入 SUBMITTED+UNKNOWN（frozen=False, unknown_recovering=True）。"""
    wal = str(tmp_path / "submitted.wal")
    _make_clean_submitted_wal(wal, batch_id)
    ea = SimEA(BatchChannel(MemoryBackend()), verbose=False, wal_path=wal)
    st = ea.simulate_restart(batch_id)
    # 完好快照 SUBMITTED + 已授权 → UNKNOWN_STATE_SUBMITTED，不 frozen
    assert st == "UNKNOWN_STATE_SUBMITTED", st
    assert ea.frozen is False
    assert ea.unknown_recovering is True
    return ea, wal, batch_id


# ============ H GPT八轮 P1-1：未对账 UNKNOWN 禁止新批次覆盖 WAL ============
def test_H_submitted_unknown_rejects_new_batch(tmp_path):
    """WAL 完好但 SUBMITTED 未对账 → 新批次 EXECUTE_BATCH 必须被拒，旧 WAL 逐字节不变。"""
    ea, wal, old_batch = _submitted_unknown_ea(tmp_path)
    before = _wal_bytes(wal)
    ea.acked_types.clear()
    ea._handle(_cmd(CMD_EXECUTE_BATCH, "new-batch", tickets=_tickets(base=7601), seq=600))
    from f3_link import ACK_FENCE_REJECT, ACK_PERSISTED
    assert ACK_FENCE_REJECT in ea.acked_types, "未对账 UNKNOWN 应回 FENCE_REJECT"
    assert ACK_PERSISTED not in ea.acked_types, "未对账 UNKNOWN 不得接受新批次"
    assert _wal_bytes(wal) == before, "未对账 UNKNOWN 的旧 WAL 不得被新批次覆盖"
    assert all(k[0] == old_batch for k in ea.intents), "不得新建其他批次意图"


def test_H2_submitted_unknown_all_commands_no_bypass(tmp_path):
    """未对账 UNKNOWN 下，REVOKE/GRANT/EMERGENCY/CALL_AUTHORIZED 均不得绕过门禁。"""
    from f3_link import CMD_REVOKE, CMD_GRANT, CMD_EMERGENCY_NOTICE, CMD_CALL_AUTHORIZED
    for ct in (CMD_REVOKE, CMD_GRANT, CMD_EMERGENCY_NOTICE, CMD_CALL_AUTHORIZED):
        ea, wal, old_batch = _submitted_unknown_ea(tmp_path)
        before = _wal_bytes(wal)
        old_orders = ea.orders_placed
        ea._handle(_cmd(ct, old_batch, tickets=_tickets(base=7701), seq=700 + ct))
        assert _wal_bytes(wal) == before, f"cmd={ct} 不得改写未对账 WAL"
        assert ea.orders_placed == old_orders, f"cmd={ct} 不得下单"
        assert ea.unknown_recovering is True, f"cmd={ct} 不得清除 UNKNOWN"


def test_H3_normal_completed_batch_still_allows_next(tmp_path):
    """正常完成批次后 unknown_recovering=False → 下一批次允许（不误伤正常多批次）。"""
    ea = SimEA(BatchChannel(MemoryBackend()), verbose=False, wal_path=None)
    # 模拟正常完成一个批次：EXECUTE_BATCH → unknown 必须为 False
    ea._handle(_cmd(CMD_EXECUTE_BATCH, "batch-1", tickets=_tickets()))
    assert ea.unknown_recovering is False, "正常 EXECUTE_BATCH 不得置 UNKNOWN"
    # 下一批次应正常放行
    ea.acked_types.clear()
    ea._handle(_cmd(CMD_EXECUTE_BATCH, "batch-2", tickets=_tickets(base=7801), seq=800))
    from f3_link import ACK_PERSISTED
    assert ACK_PERSISTED in ea.acked_types or any(k[0] == "batch-2" for k in ea.intents), \
        "正常完成后的下一批次不应被冻结门禁误伤"


def test_MQL5_frozen_gate_source_rules():
    src = _mql5_src()
    # PR-1D：版本号随 mq5 升至 2.45, 断言改为 >=2.44（不再硬编码精确值）
    _ver = src.split('#property version')[1].split('"')[1]
    assert tuple(int(x) for x in _ver.split('.')) >= (2, 44)
    assert "bool FrozenGateReject(XCBatchHeader &h, int count)" in src
    assert 'if(!g_walCorrupt && g_state != "FROZEN" && !g_recoveryUnknown) return(false);' in src
    gate = src.find("if(FrozenGateReject(h, count)) return;")
    assert gate > 0
    # PR-1D：CMD_BATCH_COMPLETE（唯一解冻入口）必须在门禁之前；其余命令分支在门禁之后。
    # 原 `gate < XCAckItem items[]声明` 是过时断言（items 数组声明在 OnCommand 顶部、
    # gate 之前属正常结构，声明不等于执行命令），门禁语义由下列命令分支顺序断言覆盖。
    assert gate > src.find("if(h.command_type == CMD_BATCH_COMPLETE)")
    assert gate < src.find("if(h.command_type == CMD_EXECUTE_BATCH)")
    assert gate < src.find("if(h.command_type == CMD_REVOKE)")
    assert "REVOKE 不得把 FROZEN 解锁为 IDLE" in src
    # GPT 八轮 P1-1：门禁条件必须含 g_recoveryUnknown（拦截未对账 UNKNOWN 覆盖 WAL）。
    cond_line = [ln for ln in src.splitlines() if "return(false);" in ln and "g_walCorrupt" in ln]
    assert cond_line, "门禁条件行缺失"
    assert all("g_recoveryUnknown" in ln for ln in cond_line), \
        "门禁条件必须引用 g_recoveryUnknown（八轮 P1-1）"
