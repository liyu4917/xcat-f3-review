# -*- coding: utf-8 -*-
"""
F3 · MQL5 vs Python checksum 双端交叉验证

MQL5 执行 EA 原型（XCAT_BatchExecutor.mq5，#define XCAT_F3_SELFTEST）挂图表后，
OnInit 会把固定向量 + 真实结构体快照的 FNV-1a-64 写入
MQL5/Files/xcat_f3_checksum_mql5.csv。本脚本：
  1. 用 F2 冻结的 fnv1a64（与 f2_shm_channel.py 同源）独立算出每个向量的期望值
  2. 读取 MQL5 CSV，逐项比对；任一不一致 => FAIL（双端 checksum 不兼容，EA 会丢命令）

用法：
  python f3_checksum_crosscheck.py --mql5 <path-to-xcat_f3_checksum_mql5.csv>
  python f3_checksum_crosscheck.py --print-expected        # 仅打印期望值（挂 EA 前先看）
"""
from __future__ import annotations

import argparse
import ctypes
import sys

from xc_batch_shm import XCAckHeader, XCBatchHeader, SIDE_BUY
from f2_shm_channel import _to_i64, fnv1a64

BATCH_ID_BYTES = 36
CMD_SLOT_OFF = 0
CMD_CHECKSUM_OFF = 72
ACK_SLOT_OFF = 0
ACK_CHECKSUM_OFF = 40


def _set_arr(arr, s: str):
    raw = s.encode("ascii")
    for i in range(len(arr)):
        arr[i] = raw[i] if i < len(raw) else 0


def _struct_bytes_zeroed(struct_obj, slot_off, checksum_off) -> bytes:
    """StructToCharArray + 清空 slot_state[4B]/checksum[8B]，与 MQL5 自检同口径。"""
    b = bytearray(bytes(struct_obj))
    b[slot_off:slot_off + 4] = b"\x00" * 4
    b[checksum_off:checksum_off + 8] = b"\x00" * 8
    return bytes(b)


def expected_vectors() -> dict[str, int]:
    """返回 label -> 有符号 int64 checksum（Python F2 算法）。"""
    out = {}
    out["a"] = _to_i64(fnv1a64(b"a"))
    out["abc"] = _to_i64(fnv1a64(b"abc"))
    out["empty"] = _to_i64(fnv1a64(b""))

    # 真实 XCBatchHeader 快照（与 MQL5 SelfTest 中字段完全一致）
    h = XCBatchHeader()
    ctypes.memset(ctypes.addressof(h), 0, ctypes.sizeof(h))
    h.slot_state = 2          # SLOT_READY
    h.generation = 7
    h.command_seq = 9
    h.writer_epoch = 1
    h.command_type = 1        # CMD_EXECUTE_BATCH
    h.direction = 0
    h.lease_version = 3
    h.grant_seq = 9
    h.emergency_epoch = 2
    h.ticket_count = 2
    h.created_at_ms = 1000
    h.checksum = 12345
    _set_arr(h.batch_id, "11111111-2222-3333-4444-555555555555")
    out["XCBatchHeader"] = _to_i64(fnv1a64(
        _struct_bytes_zeroed(h, CMD_SLOT_OFF, CMD_CHECKSUM_OFF)))

    # 真实 XCAckHeader 快照
    ah = XCAckHeader()
    ctypes.memset(ctypes.addressof(ah), 0, ctypes.sizeof(ah))
    ah.slot_state = 2
    ah.generation = 1
    ah.result_seq = 1
    ah.ack_type = 4           # ACK_RESULT
    ah.batch_id_len = 36
    ah.item_count = 1
    ah.created_at_ms = 2000
    ah.checksum = -1
    _set_arr(ah.batch_id, "11111111-2222-3333-4444-555555555555")
    out["XCAckHeader"] = _to_i64(fnv1a64(
        _struct_bytes_zeroed(ah, ACK_SLOT_OFF, ACK_CHECKSUM_OFF)))
    return out


def parse_mql5_csv(path: str) -> dict[str, int]:
    """解析 MQL5 CSV，返回 label -> 有符号 int64。

    注意：MQL5 用 FILE_ANSI 写文件时，若内容全是 ASCII（本自检的标签+数字即是），
    字节流是纯 ASCII、无 BOM。此时绝不能用 utf-16 解码——它不会报错，但会把
    字节两两组合成乱码，导致所有向量行解析不到（曾因此误判 FAIL）。只有检测到
    UTF-16 BOM 才用 utf-16，否则一律 utf-8（ASCII 是其子集）→ gbk 回退。
    """
    raw = open(path, "rb").read()
    if raw[:2] in (b"\xff\xfe", b"\xfe\xff"):
        txt = raw.decode("utf-16")
    else:
        txt = None
        for enc in ("utf-8", "gbk", "cp936"):
            try:
                txt = raw.decode(enc)
                break
            except Exception:
                continue
        if txt is None:
            raise RuntimeError("无法解码 MQL5 CSV")
    out = {}
    for line in txt.splitlines():
        if line.startswith("VEC,") or line.startswith("STRUCT,"):
            _, label, val = line.split(",", 2)
            out[label] = _hex_to_i64(val)
    return out


def _hex_to_i64(s: str) -> int:
    """兼容有符号十进制(%I64d)与十六进制(%I64x)两种输出。"""
    s = s.strip()
    if s.startswith(("0x", "0X")):
        return _to_i64(int(s, 16))
    # MQL5 %I64d 输出有符号十进制,直接解析
    try:
        return int(s, 10)
    except ValueError:
        # 兜底:纯十六进制串(无前缀)
        return _to_i64(int(s, 16))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--mql5", help="MQL5 自检 CSV 路径")
    ap.add_argument("--print-expected", action="store_true")
    args = ap.parse_args()

    exp = expected_vectors()
    if args.print_expected:
        print("=== Python F2 期望值（有符号 int64 / 十六进制无符号）===")
        for k, v in exp.items():
            print(f"  {k:16s} {v:>20d}  {v & 0xFFFFFFFFFFFFFFFF:016X}")
        return 0

    if not args.mql5:
        ap.error("需要 --mql5 <csv> 或 --print-expected")

    got = parse_mql5_csv(args.mql5)
    print(f"=== checksum 双端交叉验证（MQL5: {args.mql5}）===")
    failures = []
    for label, ev in exp.items():
        if label not in got:
            failures.append(f"{label}: MQL5 CSV 缺失")
            print(f"  [FAIL] {label:16s} 期望 {ev & 0xFFFFFFFFFFFFFFFF:016X}，MQL5 缺失")
            continue
        gv = got[label]
        ok = gv == ev
        print(f"  [{'OK' if ok else 'FAIL'}] {label:16s} "
              f"Python {ev & 0xFFFFFFFFFFFFFFFF:016X}  MQL5 {gv & 0xFFFFFFFFFFFFFFFF:016X}")
        if not ok:
            failures.append(f"{label}: Python={ev:#x} MQL5={gv:#x}")
    if failures:
        print("\n判定：FAIL —— 双端 checksum 不兼容，EA 会丢弃命令/ACK！")
        for f in failures:
            print("  -", f)
        return 1
    print(f"\n判定：PASS —— {len(exp)} 项 checksum 双端逐字节一致。")
    return 0


if __name__ == "__main__":
    sys.exit(main())
