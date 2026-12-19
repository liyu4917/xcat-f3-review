# -*- coding: utf-8 -*-
"""探测 GPT 第九轮'磁盘完全不可写边界'：marker 与 WAL 都写失败后重启 EA。
不预设结论，打印真实状态。"""
import os
import tempfile

from f2_shm_channel import MemoryBackend, BatchChannel
from f3_link_ea_sim import SimEA
from f3_link import (
    CMD_EXECUTE_BATCH, CMD_CALL_AUTHORIZED, CMD_EMERGENCY_NOTICE,
    CMD_CALL_AUTH_REJECTED, ACK_RESULT, ACK_PERSISTED, ACK_FENCE_REJECT,
)

BID = "disk-ro-granted"


def clean_granted_rows():
    return [(7001 + i, 8001 + i, f"cid-ro-{i:04d}", 1, 7, 3, 0, 0) for i in range(2)]


def write_wal(path, bid, state_code, rows):
    body = "".join(f"{bid}|{t}|{ident}|{cid}|{lease}|{gseq}|{ep}|{rq}|{au}\n"
                   for (t, ident, cid, lease, gseq, ep, rq, au) in rows)
    head = f"WAL2|{bid}|{state_code}|{len(rows)}|{len(rows)}|"
    snap = head + SimEA._wal_checksum(head, body) + "\n" + body
    with open(path, "w", encoding="latin-1", newline="\n") as f:
        f.write(snap)
    return snap


def cmd(ct, bid, seq=50, tickets=None):
    return {"command_type": ct, "batch_id": bid, "tickets": tickets or [],
            "command_seq": seq, "lease_version": 1, "grant_seq": 7,
            "emergency_epoch": 3, "direction": 1}


def tickets(n=2, base=7001):
    return [{"position_ticket": base + i, "position_identifier": 8001 + i,
             "lease_version": 1, "grant_seq": 7, "emergency_epoch": 3} for i in range(n)]


def probe(label, ct):
    d = tempfile.mkdtemp(prefix="diskro_")
    wal = os.path.join(d, "wal.csv")
    write_wal(wal, BID, 1, clean_granted_rows())  # state=1 GRANTED
    before = open(wal, "rb").read()
    ea = SimEA(BatchChannel(MemoryBackend()), verbose=False, wal_path=wal)

    # 模拟磁盘完全不可写：marker 写失败 + WAL 写失败（两者都 patch 成失败）
    orig_marker, orig_persist = ea._set_freeze_marker, ea._wal_persist
    ea._set_freeze_marker = lambda: False
    ea._wal_persist = lambda b, s: False
    try:
        ea._handle(cmd(ct, BID, seq=50))
    finally:
        ea._set_freeze_marker, ea._wal_persist = orig_marker, orig_persist

    marker_exists = os.path.exists(ea.freeze_marker_path) if ea.freeze_marker_path else False
    wal_after_cmd = open(wal, "rb").read()

    # 重启：磁盘恢复可读（marker 仍不存在、旧 WAL 合法 GRANTED）
    st = ea.simulate_restart(BID)

    # 残留旧 CMD7 是否被执行
    ea.acked_types.clear()
    ea._handle(cmd(CMD_CALL_AUTHORIZED, BID, seq=91, tickets=tickets()))
    old_cmd7_result = ACK_RESULT in ea.acked_types
    old_cmd7_fence = ACK_FENCE_REJECT in ea.acked_types

    # 新 EXECUTE_BATCH 是否被接受
    ea.acked_types.clear()
    ea._handle(cmd(CMD_EXECUTE_BATCH, "NEW-batch", seq=92, tickets=tickets(base=9101)))
    new_batch_persisted = ACK_PERSISTED in ea.acked_types
    new_batch_fence = ACK_FENCE_REJECT in ea.acked_types

    print(f"\n[{label}]")
    print(f"  marker_exists after cmd : {marker_exists}")
    print(f"  wal unchanged by cmd    : {wal_after_cmd == before}")
    print(f"  restart state           : {st}")
    print(f"  frozen / unknown_recov  : {ea.frozen} / {ea.unknown_recovering}")
    print(f"  old CMD7 -> ACK_RESULT  : {old_cmd7_result}  FENCE_REJECT: {old_cmd7_fence}")
    print(f"  NEW batch -> PERSISTED  : {new_batch_persisted}  FENCE_REJECT: {new_batch_fence}")
    print(f"  wal bytes still original: {open(wal, 'rb').read() == before}")
    return dict(st=st, frozen=ea.frozen, old_cmd7=old_cmd7_result,
                new_ok=new_batch_persisted)


if __name__ == "__main__":
    print("=" * 70)
    print("磁盘完全不可写（marker + WAL 都失败）→ 重启 EA：真实探测")
    print("=" * 70)
    a = probe("CMD8 (CALL_AUTH_REJECTED)", CMD_CALL_AUTH_REJECTED)
    b = probe("EMERGENCY", CMD_EMERGENCY_NOTICE)
    print("\n" + "=" * 70)
    print("结论提示：EA 侧无 marker 无法持久化冻结 → 需看 worker DB fence 兜底")
    print("=" * 70)
