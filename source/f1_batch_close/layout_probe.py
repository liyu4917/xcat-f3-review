# -*- coding: utf-8 -*-
"""
F1 · §6.5 布局测试（Python / ctypes 侧）

F0 冻结要求（§6.5）：
  1. ctypes 与 MQL5 各自打印 sizeof 与**每个字段 offset**，自动化比对一致后才允许进入 F1 实现（不只测 sizeof）。
  2. P1-2 整数标识专项：2^53+1 极大 ticket 双端写入→读取往返，验证 ulong 无损。
  3. P0-2 双 ticket 语义：position_ticket / position_identifier 分别写入读回，不串位。
  4. P0-3 fence 字段：emergency_epoch / fence_epoch_checked ulong 往返一致。
  5. P0-A1/P0-A3 提交边界字段：command_type=5/6、ack_type=6..10、submit_intent_state={0,1,2,3}、
     call_attempted={0,1} 双端语义一致；client_intent_id 原值回传；terminal_request_id ulong 往返。
  6. batch_id_len 语义明确为有效字节数。
  7. 双端小端对齐一致。

本脚本产出 layout_python.json，供 layout_compare.py 与 MQL5 探针结果比对。

**offset 不凭注释手算**：同时用两种独立方法测量
  (a) ctypes 结构体元数据 offset（编译器布局）
  (b) 哨兵值字节扫描 offset（把字段写成唯一字节模式后，在序列化结果里定位）
两者必须一致，否则说明序列化与声明布局不符。
"""
import ctypes
import json
import platform
import struct
import sys

sys.path.insert(0, __import__("os").path.dirname(__import__("os").path.abspath(__file__)))

from xc_batch_shm import (  # noqa: E402
    STRUCTS, XCBatchHeader, XCBatchTicket, XCAckHeader, XCAckItem,
    MAX_BATCH_TICKETS, BATCH_ID_BYTES, SYMBOL_BYTES, RESERVED_BYTES,
    CMD_EMERGENCY_NOTICE, CMD_MARK_CALL_ATTEMPTED,
    ACK_SUBMIT_INTENT_GRANTED, ACK_SUBMIT_INTENT_REJECT, ACK_FENCE_REJECT,
    ACK_CALL_ATTEMPT_GRANTED, ACK_CALL_ATTEMPT_REJECT,
    SUBMIT_INTENT_NONE, SUBMIT_INTENT_GRANTED, SUBMIT_INTENT_REJECT, CALL_ATTEMPT_GRANTED,
    cmd_region_size, ack_region_size,
)

# ---------------------------------------------------------------- 哨兵值
# 每个字段用**互不重叠的字节模式**，保证字节扫描时该模式在整个结构体内只出现一次。
# 所有 i64/u64 哨兵字节值均 < 0x80，避免符号位歧义；i32 哨兵均 < 2^31。

def _b(start, n):
    return bytes(range(start, start + n))


SENTINELS = {
    "XCBatchHeader": [
        ("slot_state", "i32", 0x10101010),
        ("generation", "i64", 0x1111111111111111),
        ("command_seq", "i64", 0x2222222222222222),
        ("writer_epoch", "i64", 0x3333333333333333),
        ("command_type", "i32", 0x20202020),
        ("direction", "i32", 0x30303030),
        ("lease_version", "u64", 0x4444444444444444),
        ("grant_seq", "u64", 0x5555555555555555),
        ("emergency_epoch", "u64", 0x6666666666666666),
        ("ticket_count", "i32", 0x40404040),
        ("created_at_ms", "i64", 0x1212121212121212),
        ("checksum", "i64", 0x1313131313131313),
        ("batch_id", "bytes", _b(0xA0, BATCH_ID_BYTES)),
        ("reserved", "bytes", _b(0xD0, RESERVED_BYTES)),
    ],
    "XCBatchTicket": [
        ("position_ticket", "u64", 0x1111111111111111),
        ("position_identifier", "u64", 0x2222222222222222),
        ("mapping_id", "i64", 0x3333333333333333),
        ("side", "i32", 0x40404040),
        ("volume", "f64", 0.1),
        ("snapshot_version", "i64", 0x5555555555555555),
        ("volume_step", "f64", 0.01),
        ("symbol", "bytes", _b(0xA0, SYMBOL_BYTES)),
        ("reserved", "bytes", _b(0xD0, RESERVED_BYTES)),
    ],
    "XCAckHeader": [
        ("slot_state", "i32", 0x10101010),
        ("generation", "i64", 0x1111111111111111),
        ("result_seq", "i64", 0x2222222222222222),
        ("ack_type", "i32", 0x30303030),
        ("batch_id_len", "i32", 0x40404040),
        ("item_count", "i32", 0x50505050),
        ("created_at_ms", "i64", 0x3333333333333333),
        ("checksum", "i64", 0x4444444444444444),
        ("batch_id", "bytes", _b(0xA0, BATCH_ID_BYTES)),
        ("reserved", "bytes", _b(0xD0, RESERVED_BYTES)),
    ],
    "XCAckItem": [
        ("position_ticket", "u64", 0x1111111111111111),
        ("position_identifier", "u64", 0x2222222222222222),
        ("lease_version", "u64", 0x3333333333333333),
        ("grant_seq", "u64", 0x4444444444444444),
        ("fence_epoch_checked", "u64", 0x5555555555555555),
        ("submit_intent_state", "i32", 0x60606060),
        ("call_attempted", "i32", 0x70707070),
        ("submit_retcode", "i32", 0x0A0A0A0A),
        ("submit_result", "i64", 0x1212121212121212),
        ("deal_count", "i32", 0x0B0B0B0B),
        ("closed_volume_units", "i64", 0x1313131313131313),
        ("remaining_volume_units", "i64", 0x1414141414141414),
        ("client_intent_id", "bytes", _b(0xA0, BATCH_ID_BYTES)),
        ("terminal_request_id", "u64", 0x1515151515151515),
        ("reserved", "bytes", _b(0xD0, RESERVED_BYTES)),
    ],
}

_PACK = {"i32": "<i", "i64": "<q", "u64": "<Q", "f64": "<d"}


def _needle(kind, value):
    if kind == "bytes":
        return value
    return struct.pack(_PACK[kind], value)


def _find_all(hay, needle):
    out, start = [], 0
    while True:
        i = hay.find(needle, start)
        if i < 0:
            return out
        out.append(i)
        start = i + 1


def _set_field(obj, name, kind, value):
    if kind == "bytes":
        arr = getattr(obj, name)
        for i, b in enumerate(value):
            arr[i] = b
    else:
        setattr(obj, name, value)


def _get_field(obj, name, kind):
    if kind == "bytes":
        return bytes(getattr(obj, name))
    return getattr(obj, name)


# ---------------------------------------------------------------- 布局测量

def measure_struct(name):
    cls = STRUCTS[name]
    size = ctypes.sizeof(cls)
    fields = []
    ok = True
    for fname, kind, sentinel in SENTINELS[name]:
        fld = getattr(cls, fname)
        ctypes_offset, fsize = fld.offset, fld.size

        # (b) 独立字节扫描：只写该字段，其余清零，在序列化结果里定位哨兵模式
        obj = cls()
        ctypes.memset(ctypes.byref(obj), 0, size)
        _set_field(obj, fname, kind, sentinel)
        raw = ctypes.string_at(ctypes.byref(obj), size)
        hits = _find_all(raw, _needle(kind, sentinel))
        scan_offset = hits[0] if hits else -1
        unique = len(hits) == 1
        consistent = (scan_offset == ctypes_offset) and unique
        if not consistent:
            ok = False
        fields.append({
            "name": fname,
            "kind": kind,
            "offset": ctypes_offset,
            "size": fsize,
            "bytescan_offset": scan_offset,
            "bytescan_matches": len(hits),
            "consistent": consistent,
        })
    return {"sizeof": size, "fields": fields, "self_consistent": ok}


# ---------------------------------------------------------------- 往返测试

def _roundtrip(cls, fill):
    a = cls()
    ctypes.memset(ctypes.byref(a), 0, ctypes.sizeof(cls))
    for k, v in fill.items():
        _set_field(a, k, "bytes" if isinstance(v, (bytes, bytearray)) else _kind_of(cls, k), v)
    raw = ctypes.string_at(ctypes.byref(a), ctypes.sizeof(cls))
    b = cls()
    ctypes.memset(ctypes.byref(b), 0, ctypes.sizeof(cls))
    ctypes.memmove(ctypes.byref(b), raw, ctypes.sizeof(cls))
    return a, b, raw


_KIND_BY_FIELD = {}
for _sn, _items in SENTINELS.items():
    for _fn, _k, _v in _items:
        _KIND_BY_FIELD[(_sn, _fn)] = _k


def _kind_of(cls, fname):
    return _KIND_BY_FIELD[(cls.__name__, fname)]


def run_roundtrip_tests():
    results = []
    BIG = (1 << 53) + 1          # 9007199254740993，超出 double 精确范围

    def check(name, cond, detail=""):
        results.append({"name": name, "ok": bool(cond), "detail": detail})

    # --- P1-2：极大 ticket 往返无损 + P0-2：双 ticket 不串位 ---
    a, b, _ = _roundtrip(XCBatchTicket, {
        "position_ticket": BIG,
        "position_identifier": BIG + 2,
        "mapping_id": (1 << 62) + 7,
        "snapshot_version": (1 << 61) + 9,
        "side": 1,
        "volume": 0.01,
        "volume_step": 0.01,
        "symbol": b"XAUUSD",
    })
    check("P1-2 position_ticket 2^53+1 往返无损", b.position_ticket == BIG, f"写入 {BIG} 读回 {b.position_ticket}")
    check("P0-2 position_ticket / position_identifier 不串位",
          b.position_ticket == BIG and b.position_identifier == BIG + 2,
          f"ticket={b.position_ticket} identifier={b.position_identifier}")
    check("P1-2 mapping_id / snapshot_version 极大值无损",
          b.mapping_id == (1 << 62) + 7 and b.snapshot_version == (1 << 61) + 9,
          f"mapping_id={b.mapping_id} snapshot_version={b.snapshot_version}")
    check("symbol 字节往返", bytes(b.symbol).rstrip(b"\x00") == b"XAUUSD")

    # --- P0-3：fence / emergency_epoch ulong 往返 ---
    a, b, _ = _roundtrip(XCBatchHeader, {
        "emergency_epoch": (1 << 63) + 12345,
        "lease_version": (1 << 60) + 1,
        "grant_seq": (1 << 60) + 2,
        "generation": (1 << 62) + 3,
        "command_seq": (1 << 62) + 4,
        "writer_epoch": (1 << 62) + 5,
        "created_at_ms": 1797057859025,
        "checksum": -1,
        "ticket_count": MAX_BATCH_TICKETS,
        "batch_id": b"7f3c1a2e-9b4d-4c8a-b1e2-0d5f6a7c8b90",
    })
    check("P0-3 emergency_epoch ulong 往返（>2^63）", b.emergency_epoch == (1 << 63) + 12345, str(b.emergency_epoch))
    check("P1-2/P1-3 lease_version / grant_seq ulong 往返",
          b.lease_version == (1 << 60) + 1 and b.grant_seq == (1 << 60) + 2)
    check("generation / command_seq / writer_epoch int64 往返",
          b.generation == (1 << 62) + 3 and b.command_seq == (1 << 62) + 4 and b.writer_epoch == (1 << 62) + 5)
    check("created_at_ms / checksum 往返", b.created_at_ms == 1797057859025 and b.checksum == -1)
    check("batch_id 36 字节往返", bytes(b.batch_id).rstrip(b"\x00") == b"7f3c1a2e-9b4d-4c8a-b1e2-0d5f6a7c8b90")

    a, b, _ = _roundtrip(XCAckItem, {
        "fence_epoch_checked": (1 << 63) + 12345,
        "terminal_request_id": (1 << 62) + 99,
        "client_intent_id": b"5a1c9e77-2b3d-4f60-8a91-7c2e4d6f8a03",
        "closed_volume_units": 60,
        "remaining_volume_units": 40,
        "deal_count": 2,
    })
    check("P0-3 fence_epoch_checked ulong 往返", b.fence_epoch_checked == (1 << 63) + 12345)
    check("P0-A1 terminal_request_id ulong 往返", b.terminal_request_id == (1 << 62) + 99)
    check("P0-A1 client_intent_id 原值回传（EA 生成，非 MQL5 request_id）",
          bytes(b.client_intent_id).rstrip(b"\x00") == b"5a1c9e77-2b3d-4f60-8a91-7c2e4d6f8a03")
    check("整数单位 closed/remaining_volume_units 往返",
          b.closed_volume_units == 60 and b.remaining_volume_units == 40)

    # --- P0-A3：command_type=5/6、ack_type=6..10、submit_intent_state、call_attempted ---
    for ct in (CMD_EMERGENCY_NOTICE, CMD_MARK_CALL_ATTEMPTED):
        a, b, _ = _roundtrip(XCBatchHeader, {"command_type": ct})
        check(f"command_type={ct} 往返", b.command_type == ct)
    for at in (ACK_SUBMIT_INTENT_GRANTED, ACK_SUBMIT_INTENT_REJECT, ACK_FENCE_REJECT,
               ACK_CALL_ATTEMPT_GRANTED, ACK_CALL_ATTEMPT_REJECT):
        a, b, _ = _roundtrip(XCAckHeader, {"ack_type": at})
        check(f"ack_type={at} 往返", b.ack_type == at)
    for st in (SUBMIT_INTENT_NONE, SUBMIT_INTENT_GRANTED, SUBMIT_INTENT_REJECT, CALL_ATTEMPT_GRANTED):
        a, b, _ = _roundtrip(XCAckItem, {"submit_intent_state": st})
        check(f"submit_intent_state={st} 往返", b.submit_intent_state == st)
    for ca in (0, 1):
        a, b, _ = _roundtrip(XCAckItem, {"call_attempted": ca})
        check(f"call_attempted={ca} 往返", b.call_attempted == ca)

    # --- batch_id_len 语义：有效字节数 ---
    bid = b"7f3c1a2e-9b4d-4c8a-b1e2-0d5f6a7c8b90"
    a, b, _ = _roundtrip(XCAckHeader, {"batch_id": bid, "batch_id_len": len(bid)})
    check("batch_id_len 为有效字节数语义", b.batch_id_len == len(bid) == 36, f"len={b.batch_id_len}")

    # --- 小端一致性：手工解包验证 ---
    obj = XCBatchTicket()
    ctypes.memset(ctypes.byref(obj), 0, ctypes.sizeof(XCBatchTicket))
    obj.position_ticket = BIG
    raw = ctypes.string_at(ctypes.byref(obj), ctypes.sizeof(XCBatchTicket))
    off = XCBatchTicket.position_ticket.offset
    check("双端小端一致（position_ticket 字节序）",
          struct.unpack_from("<Q", raw, off)[0] == BIG,
          f"offset={off} bytes={raw[off:off+8].hex()}")

    # --- 区域长度 ---
    check("MAX_BATCH_TICKETS=64 边界常量", MAX_BATCH_TICKETS == 64)
    check("命令区/结果区长度可计算",
          cmd_region_size() == ctypes.sizeof(XCBatchHeader) + ctypes.sizeof(XCBatchTicket) * 64
          and ack_region_size() == ctypes.sizeof(XCAckHeader) + ctypes.sizeof(XCAckItem) * 64,
          f"cmd={cmd_region_size()} ack={ack_region_size()}")

    return results


def main():
    manifest = {
        "generated_by": "python-ctypes",
        "python": platform.python_version(),
        "platform": platform.platform(),
        "pointer_bits": ctypes.sizeof(ctypes.c_void_p) * 8,
        "structs": {},
    }
    all_ok = True
    for name in ("XCBatchHeader", "XCBatchTicket", "XCAckHeader", "XCAckItem"):
        m = measure_struct(name)
        manifest["structs"][name] = m
        all_ok = all_ok and m["self_consistent"]

    rt = run_roundtrip_tests()
    manifest["roundtrip"] = rt
    rt_ok = all(r["ok"] for r in rt)

    manifest["region"] = {
        "MAX_BATCH_TICKETS": MAX_BATCH_TICKETS,
        "cmd_region_size": cmd_region_size(),
        "ack_region_size": ack_region_size(),
    }
    manifest["all_self_consistent"] = all_ok
    manifest["roundtrip_all_ok"] = rt_ok

    out = __import__("os").path.join(__import__("os").path.dirname(__import__("os").path.abspath(__file__)),
                                       "layout_python.json")
    with open(out, "w", encoding="utf-8") as f:
        json.dump(manifest, f, ensure_ascii=False, indent=2)

    print("=" * 72)
    print("F1 §6.5 布局测试 · Python/ctypes 侧")
    print("=" * 72)
    for name, m in manifest["structs"].items():
        flag = "OK" if m["self_consistent"] else "FAIL"
        print(f"\n[{flag}] {name}  sizeof={m['sizeof']}")
        for fl in m["fields"]:
            mark = "  " if fl["consistent"] else "!!"
            print(f"{mark} offset={fl['offset']:>4} size={fl['size']:>3} "
                  f"scan={fl['bytescan_offset']:>4} hits={fl['bytescan_matches']}  {fl['name']} ({fl['kind']})")
    print("\n" + "-" * 72)
    print("往返测试：")
    for r in rt:
        print(("  PASS " if r["ok"] else "  FAIL ") + r["name"] + (f"  [{r['detail']}]" if r["detail"] else ""))
    print("-" * 72)
    print(f"布局自洽: {all_ok}    往返全过: {rt_ok}")
    print(f"命令区={manifest['region']['cmd_region_size']} 字节  "
          f"结果区={manifest['region']['ack_region_size']} 字节")
    print(f"清单已写入: {out}")
    print("=" * 72)
    return 0 if (all_ok and rt_ok) else 1


if __name__ == "__main__":
    raise SystemExit(main())
