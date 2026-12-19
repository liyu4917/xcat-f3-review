# -*- coding: utf-8 -*-
"""
F2 · 批次全平共享内存命令通道（Python / worker 侧）

对应 F0 §6.1 命名、§6.2 一致性协议、§6.3 命令结构、§6.4 结果结构。
**本模块只新增 F2 批次专用映射，绝不改动快车道 v1 映射**
（Global\\XCATCross_v1 / XCHeader / XCEvent 保持原样）。

三块专用对象：
  Global\\XCATCross_BatchCmd_v1    命令区：worker 单写，EA 单读
  Global\\XCATCross_BatchAck_v1    结果区：EA 单写，worker 单读
  Global\\XCATCross_BatchEvent_v1  唤醒事件：任一侧写完置位

§6.2 一致性协议实现要点：
  1. 单写者：CommandWriter 持 RLock，同一 region 只有一个写者；ACK 区由 EA 写。
  2. slot_state：EMPTY/WRITING/READY/ACKED，独立 int32。
  3. generation：独立 int64 单调序号，与 payload 分离。
  4. 写端：置 WRITING → 写 payload + checksum → 最后原子置 READY。
  5. 读端：读 generation+slot_state → 复制快照 → 再读 generation+slot_state，
     不一致或 slot_state≠READY 则丢弃重试（防撕裂）。
  6. ACK/RESULT 用 result_seq，旧序号丢弃。
  7. ticket_count > MAX_BATCH_TICKETS 明确拒绝，不静默截断。

checksum 算法（F0 未规定具体算法，F2 冻结如下，双端必须一致）：
  FNV-1a 64-bit。输入 = 已用区域原始字节（header + N 个 item），
  先将 slot_state[0:4] 与 checksum 字段[8B] 置 0（写端在置 READY 前计算，
  读端在复制快照后计算，二者 slot_state 不同，故必须排除该字段）。
  offset basis=0xCBF29CE484222325, prime=0x100000001B3，逐字节 h^=b; h*=prime (mod 2^64)。
  存入 c_int64 时按有符号解释（u>=2^63 则减 2^64），读端同样解释后比较。

生产环境用 WindowsBackend（kernel32），测试用 MemoryBackend（threading 模拟事件）。
"""
from __future__ import annotations

import ctypes
import threading
import time
from ctypes import wintypes
from typing import Optional

from xc_batch_shm import (
    MAX_BATCH_TICKETS,
    MAP_ACK_NAME, MAP_CMD_NAME, EVENT_BATCH_NAME,
    SLOT_ACKED, SLOT_EMPTY, SLOT_READY, SLOT_WRITING,
    XCAckHeader, XCAckItem, XCBatchHeader, XCBatchTicket,
)

FNV_OFFSET = 0xCBF29CE484222325
FNV_PRIME = 0x100000001B3
MASK64 = 0xFFFFFFFFFFFFFFFF


class ShmError(Exception):
    """共享内存通道错误基类。"""


class NotReady(ShmError):
    """槽位未就绪（EMPTY/WRITING/ACKED 或撕裂），读端应重试。"""


class TornRead(ShmError):
    """双读 generation/slot_state 不一致——检测到撕裂，丢弃。"""


class ChecksumMismatch(ShmError):
    """checksum 校验失败——payload 损坏或双端算法不一致，丢弃。"""


class TooManyTickets(ShmError):
    """ticket_count 超过 MAX_BATCH_TICKETS——明确拒绝，不截断。"""


class StaleResult(ShmError):
    """result_seq 不新于已见序号——旧结果丢弃。"""


def fnv1a64(data: bytes) -> int:
    """FNV-1a 64-bit，返回无符号 64 位整数。"""
    h = FNV_OFFSET
    for b in data:
        h ^= b
        h = (h * FNV_PRIME) & MASK64
    return h


def _to_i64(u: int) -> int:
    u &= MASK64
    return u - (1 << 64) if u >= (1 << 63) else u


def _to_u64(i: int) -> int:
    return i & MASK64


def _field_off(cls, name: str) -> int:
    return getattr(cls, name).offset


def _set_uchar_array(arr, value) -> None:
    """把 bytes/str 写入 uchar[N]（ASCII），不足补 0，超过拒绝（不静默截断）。"""
    raw = value.encode("ascii") if isinstance(value, str) else bytes(value)
    if len(raw) > len(arr):
        raise ShmError(f"id too long: {len(raw)} > {len(arr)}")
    for i in range(len(arr)):
        arr[i] = raw[i] if i < len(raw) else 0


def _get_uchar_array(arr) -> str:
    raw = bytes(arr)
    return raw.split(b"\x00", 1)[0].decode("ascii", "ignore")


# ------------------------------------------------------------------ 后端抽象
class MappedRegion:
    """一块映射视图：raw 为可 ctypes.cast 的 c_ubyte 数组。"""

    def __init__(self, raw):
        self.raw = raw  # ctypes.c_ubyte * size，支持 addressof / cast

    @property
    def size(self) -> int:
        return len(self.raw)

    def struct_at(self, offset: int, cls):
        ptr = ctypes.addressof(self.raw) + offset
        return ctypes.cast(ptr, ctypes.POINTER(cls)).contents

    def snapshot(self, n: int) -> bytes:
        return bytes(self.raw[:n])


class ShmBackend:
    """后端接口：映射区 + 事件对象。测试与实机共用上层协议代码。"""

    def open_mapping(self, name: str, size: int, create: bool) -> Optional[MappedRegion]:
        raise NotImplementedError

    def open_event(self, name: str, create: bool):
        raise NotImplementedError

    def set_event(self, ev) -> None:
        raise NotImplementedError

    def wait_event(self, ev, timeout_ms: int) -> bool:
        raise NotImplementedError

    def close(self) -> None:
        pass


class MemoryBackend(ShmBackend):
    """纯内存后端（测试用）：用 ctypes 数组模拟映射区，用 threading.Event 模拟唤醒。"""

    def __init__(self):
        self._maps: dict[str, ctypes.Array] = {}
        self._events: dict[str, threading.Event] = {}

    def open_mapping(self, name, size, create):
        if name not in self._maps:
            if not create:
                return None
            self._maps[name] = (ctypes.c_ubyte * size)()
        buf = self._maps[name]
        if len(buf) < size:
            return None
        return _MemoryRegion(buf)

    def open_event(self, name, create):
        if name not in self._events:
            if not create:
                return None
            self._events[name] = threading.Event()
        return self._events[name]

    def set_event(self, ev):
        ev.set()

    def wait_event(self, ev, timeout_ms):
        return ev.wait(timeout_ms / 1000.0)


class _MemoryRegion(MappedRegion):
    def __init__(self, buf):
        super().__init__(buf)


class WindowsBackend(ShmBackend):
    """真实 Windows 后端：kernel32 CreateFileMapping/OpenFileMapping + 事件。"""

    def __init__(self):
        if not hasattr(ctypes, "WinDLL"):
            raise ShmError("WindowsBackend 仅支持 Windows")
        k = ctypes.WinDLL("kernel32", use_last_error=True)
        k.CreateFileMappingW.restype = wintypes.HANDLE
        k.CreateFileMappingW.argtypes = [wintypes.HANDLE, ctypes.c_void_p,
                                         wintypes.DWORD, wintypes.DWORD,
                                         wintypes.DWORD, wintypes.LPCWSTR]
        k.OpenFileMappingW.restype = wintypes.HANDLE
        k.OpenFileMappingW.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.LPCWSTR]
        k.MapViewOfFile.restype = ctypes.c_void_p
        k.MapViewOfFile.argtypes = [wintypes.HANDLE, wintypes.DWORD, wintypes.DWORD,
                                    wintypes.DWORD, ctypes.c_size_t]
        k.CreateEventW.restype = wintypes.HANDLE
        k.CreateEventW.argtypes = [ctypes.c_void_p, wintypes.BOOL, wintypes.BOOL, wintypes.LPCWSTR]
        k.OpenEventW.restype = wintypes.HANDLE
        k.OpenEventW.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.LPCWSTR]
        k.SetEvent.argtypes = [wintypes.HANDLE]
        k.WaitForSingleObject.restype = wintypes.DWORD
        k.WaitForSingleObject.argtypes = [wintypes.HANDLE, wintypes.DWORD]
        k.UnmapViewOfFile.argtypes = [ctypes.c_void_p]
        k.CloseHandle.argtypes = [wintypes.HANDLE]
        self.k = k
        self._handles = []

    def open_mapping(self, name, size, create):
        FILE_MAP_ALL_ACCESS = 0xF001F
        PAGE_READWRITE = 0x04
        INVALID = wintypes.HANDLE(-1).value
        if create:
            h = self.k.CreateFileMappingW(INVALID, None, PAGE_READWRITE, 0, size, name)
        else:
            h = self.k.OpenFileMappingW(FILE_MAP_ALL_ACCESS, False, name)
        if not h:
            return None
        self._handles.append(h)
        ptr = self.k.MapViewOfFile(h, FILE_MAP_ALL_ACCESS, 0, 0, size)
        if not ptr:
            return None
        raw = ctypes.cast(ptr, ctypes.POINTER(ctypes.c_ubyte * size)).contents
        return _WinRegion(raw, ptr, self.k)

    def open_event(self, name, create):
        EVENT_ALL_ACCESS = 0x1F0003
        if create:
            h = self.k.CreateEventW(None, True, False, name)  # manual reset
        else:
            h = self.k.OpenEventW(EVENT_ALL_ACCESS, False, name)
        if h:
            self._handles.append(h)
        return h

    def set_event(self, ev):
        if ev:
            self.k.SetEvent(ev)

    def wait_event(self, ev, timeout_ms):
        if not ev:
            time.sleep(timeout_ms / 1000.0)
            return False
        rc = self.k.WaitForSingleObject(ev, timeout_ms)
        return rc == 0  # WAIT_OBJECT_0

    def close(self):
        for h in self._handles:
            self.k.CloseHandle(h)
        self._handles.clear()


class _WinRegion(MappedRegion):
    def __init__(self, raw, ptr, k):
        super().__init__(raw)
        self._ptr = ptr
        self._k = k

    def __del__(self):
        try:
            self._k.UnmapViewOfFile(self._ptr)
        except Exception:
            pass


# ------------------------------------------------------------------ 写端：命令
class CommandWriter:
    """命令区单写者：worker 侧调用。持 RLock 保证同一 region 单写。"""

    def __init__(self, backend: ShmBackend, region: MappedRegion, event):
        self.backend = backend
        self.region = region
        self.event = event
        self._lock = threading.RLock()
        self._generation = 0
        # 跨进程重启：command_seq 用时间戳毫秒作起点，严格递增且单调。
        # 不能用共享内存槽里的旧值接续——EA 内存 g_lastAppliedSeq 可能高于槽内值
        # （EA 处理过的序号不一定等于最后一条命令槽），续接会撞 stale 拒绝。
        # 时间戳远大于任何残留小序号，且每次重启都不同；与 F5 perf 的防残留做法一致。
        self._command_seq = int(time.time() * 1000) - 1_700_000_000_000

    @property
    def cmd_size(self) -> int:
        return ctypes.sizeof(XCBatchHeader) + ctypes.sizeof(XCBatchTicket) * MAX_BATCH_TICKETS

    def _checksum(self, used_len: int) -> int:
        snap = bytearray(self.region.snapshot(used_len))
        so = _field_off(XCBatchHeader, "slot_state")
        snap[so:so + 4] = b"\x00\x00\x00\x00"
        co = _field_off(XCBatchHeader, "checksum")
        snap[co:co + 8] = b"\x00" * 8
        return fnv1a64(bytes(snap))

    def write(self, *, command_type: int, batch_id: str, direction: int = 0,
              tickets: list[dict], lease_version: int = 0, grant_seq: int = 0,
              emergency_epoch: int = 0, writer_epoch: int = 1,
              now_ms: Optional[int] = None) -> int:
        """写一条命令，返回本次 generation。超过 64 单明确拒绝。"""
        if len(tickets) > MAX_BATCH_TICKETS:
            raise TooManyTickets(f"ticket_count={len(tickets)} > {MAX_BATCH_TICKETS}")
        with self._lock:
            self._generation += 1
            self._command_seq += 1
            gen = self._generation
            h = self.region.struct_at(0, XCBatchHeader)
            h.slot_state = SLOT_WRITING
            h.generation = gen
            h.command_seq = self._command_seq
            h.writer_epoch = writer_epoch
            h.command_type = command_type
            h.direction = direction
            h.lease_version = lease_version & MASK64
            h.grant_seq = grant_seq & MASK64
            h.emergency_epoch = emergency_epoch & MASK64
            h.ticket_count = len(tickets)
            h.created_at_ms = now_ms if now_ms is not None else int(time.time() * 1000)
            h.checksum = 0
            _set_uchar_array(h.batch_id, batch_id)
            for i in range(MAX_BATCH_TICKETS):
                t = self.region.struct_at(
                    ctypes.sizeof(XCBatchHeader) + i * ctypes.sizeof(XCBatchTicket),
                    XCBatchTicket)
                if i < len(tickets):
                    d = tickets[i]
                    t.position_ticket = _to_u64(int(d["position_ticket"])) & MASK64
                    t.position_identifier = _to_u64(int(d["position_identifier"])) & MASK64
                    t.mapping_id = int(d.get("mapping_id", 0))
                    t.side = int(d["side"])
                    t.volume = float(d["volume"])
                    t.snapshot_version = int(d.get("snapshot_version", 0))
                    t.volume_step = float(d["volume_step"])
                    _set_uchar_array(t.symbol, d["symbol"])
                    # F3 增补：逐票绑定字段（GPT P0-3），缺省 0/空
                    t.f3_grant_seq = _to_u64(int(d.get("f3_grant_seq", d.get("grant_seq", 0)))) & MASK64
                    t.f3_lease_version = _to_u64(int(d.get("f3_lease_version", d.get("lease_version", 0)))) & MASK64
                    t.f3_emergency_epoch = _to_u64(int(d.get("f3_emergency_epoch", d.get("emergency_epoch", 0)))) & MASK64
                    _set_uchar_array(t.f3_client_intent_id, d.get("f3_client_intent_id", d.get("client_intent_id", "")))
                else:
                    ctypes.memset(ctypes.addressof(t), 0, ctypes.sizeof(XCBatchTicket))
            used = ctypes.sizeof(XCBatchHeader) + len(tickets) * ctypes.sizeof(XCBatchTicket)
            h.checksum = _to_i64(self._checksum(used))
            # 最后一步原子置 READY：读端只在 READY 后复制，配合双读 generation 防撕裂
            h.slot_state = SLOT_READY
            self.backend.set_event(self.event)
            return gen


# ------------------------------------------------------------------ 读端：命令（EA 侧逻辑，Python 侧用于回环验证）
class CommandReader:
    """命令区读端：按 §6.2-5 双读 generation/slot_state 防撕裂。"""

    def __init__(self, region: MappedRegion):
        self.region = region

    def read(self, *, hook=None) -> Optional[dict]:
        """hook: 在读完 g1 后、复制快照前调用，用于测试注入撕裂。返回 None 表示无新命令。"""
        h = self.region.struct_at(0, XCBatchHeader)
        st1 = h.slot_state
        if st1 != SLOT_READY:
            return None
        g1 = h.generation
        count = h.ticket_count
        if count < 0 or count > MAX_BATCH_TICKETS:
            return None
        if hook:
            hook(self.region)
        used = ctypes.sizeof(XCBatchHeader) + count * ctypes.sizeof(XCBatchTicket)
        snap = self.region.snapshot(used)
        st2 = h.slot_state
        g2 = h.generation
        if st1 != st2 or g1 != g2:
            raise TornRead(f"slot_state {st1}->{st2}, generation {g1}->{g2}")
        # 校验 checksum（用快照，排除 slot_state/checksum 字段）
        b = bytearray(snap)
        so = _field_off(XCBatchHeader, "slot_state")
        b[so:so + 4] = b"\x00\x00\x00\x00"
        co = _field_off(XCBatchHeader, "checksum")
        b[co:co + 8] = b"\x00" * 8
        if _to_i64(fnv1a64(bytes(b))) != h.checksum:
            raise ChecksumMismatch("command checksum mismatch")
        h2 = ctypes.cast(ctypes.create_string_buffer(bytes(snap[:ctypes.sizeof(XCBatchHeader)])),
                         ctypes.POINTER(XCBatchHeader)).contents
        tickets = []
        for i in range(count):
            off = ctypes.sizeof(XCBatchHeader) + i * ctypes.sizeof(XCBatchTicket)
            t = ctypes.cast(ctypes.create_string_buffer(
                bytes(snap[off:off + ctypes.sizeof(XCBatchTicket)])),
                ctypes.POINTER(XCBatchTicket)).contents
            tickets.append({
                "position_ticket": _to_u64(t.position_ticket),
                "position_identifier": _to_u64(t.position_identifier),
                "mapping_id": t.mapping_id,
                "side": t.side,
                "volume": t.volume,
                "snapshot_version": t.snapshot_version,
                "volume_step": t.volume_step,
                "symbol": _get_uchar_array(t.symbol),
                "f3_grant_seq": _to_u64(t.f3_grant_seq),
                "f3_lease_version": _to_u64(t.f3_lease_version),
                "f3_emergency_epoch": _to_u64(t.f3_emergency_epoch),
                "f3_client_intent_id": _get_uchar_array(t.f3_client_intent_id),
            })
        return {
            "generation": g1,
            "command_seq": h2.command_seq,
            "writer_epoch": h2.writer_epoch,
            "command_type": h2.command_type,
            "direction": h2.direction,
            "lease_version": _to_u64(h2.lease_version),
            "grant_seq": _to_u64(h2.grant_seq),
            "emergency_epoch": _to_u64(h2.emergency_epoch),
            "ticket_count": count,
            "created_at_ms": h2.created_at_ms,
            "batch_id": _get_uchar_array(h2.batch_id),
            "tickets": tickets,
        }


# ------------------------------------------------------------------ 写端：ACK（EA 侧，Python 回环验证用）
class AckWriter:
    """结果区单写者：EA 侧逻辑，Python 侧用于回环验证。"""

    def __init__(self, backend: ShmBackend, region: MappedRegion, event):
        self.backend = backend
        self.region = region
        self.event = event
        self._lock = threading.RLock()
        self._generation = 0
        self._result_seq = 0

    @property
    def ack_size(self) -> int:
        return ctypes.sizeof(XCAckHeader) + ctypes.sizeof(XCAckItem) * MAX_BATCH_TICKETS

    def _checksum(self, used_len: int) -> int:
        snap = bytearray(self.region.snapshot(used_len))
        so = _field_off(XCAckHeader, "slot_state")
        snap[so:so + 4] = b"\x00\x00\x00\x00"
        co = _field_off(XCAckHeader, "checksum")
        snap[co:co + 8] = b"\x00" * 8
        return fnv1a64(bytes(snap))

    def write(self, *, ack_type: int, batch_id: str, items: list[dict],
              now_ms: Optional[int] = None) -> int:
        if len(items) > MAX_BATCH_TICKETS:
            raise TooManyTickets(f"item_count={len(items)} > {MAX_BATCH_TICKETS}")
        with self._lock:
            self._generation += 1
            self._result_seq += 1
            h = self.region.struct_at(0, XCAckHeader)
            h.slot_state = SLOT_WRITING
            h.generation = self._generation
            h.result_seq = self._result_seq
            h.ack_type = ack_type
            h.batch_id_len = len(batch_id.encode("ascii"))
            h.item_count = len(items)
            h.created_at_ms = now_ms if now_ms is not None else int(time.time() * 1000)
            h.checksum = 0
            _set_uchar_array(h.batch_id, batch_id)
            for i in range(MAX_BATCH_TICKETS):
                it = self.region.struct_at(
                    ctypes.sizeof(XCAckHeader) + i * ctypes.sizeof(XCAckItem), XCAckItem)
                if i < len(items):
                    d = items[i]
                    it.position_ticket = _to_u64(int(d.get("position_ticket", 0))) & MASK64
                    it.position_identifier = _to_u64(int(d.get("position_identifier", 0))) & MASK64
                    it.lease_version = _to_u64(int(d.get("lease_version", 0))) & MASK64
                    it.grant_seq = _to_u64(int(d.get("grant_seq", 0))) & MASK64
                    it.fence_epoch_checked = _to_u64(int(d.get("fence_epoch_checked", 0))) & MASK64
                    it.submit_intent_state = int(d.get("submit_intent_state", 0))
                    it.call_attempted = int(d.get("call_attempted", 0))
                    it.submit_retcode = int(d.get("submit_retcode", 0))
                    it.submit_result = int(d.get("submit_result", 0))
                    it.deal_count = int(d.get("deal_count", 0))
                    it.closed_volume_units = int(d.get("closed_volume_units", 0))
                    it.remaining_volume_units = int(d.get("remaining_volume_units", 0))
                    _set_uchar_array(it.client_intent_id, d.get("client_intent_id", ""))
                    it.terminal_request_id = _to_u64(int(d.get("terminal_request_id", 0))) & MASK64
                else:
                    ctypes.memset(ctypes.addressof(it), 0, ctypes.sizeof(XCAckItem))
            used = ctypes.sizeof(XCAckHeader) + len(items) * ctypes.sizeof(XCAckItem)
            h.checksum = _to_i64(self._checksum(used))
            h.slot_state = SLOT_READY
            self.backend.set_event(self.event)
            return self._result_seq


# ------------------------------------------------------------------ 读端：ACK（worker 侧）
class AckReader:
    """结果区读端：双读防撕裂 + checksum + result_seq 旧序号丢弃。"""

    def __init__(self, region: MappedRegion):
        self.region = region
        self._last_result_seq = 0

    def read(self, *, hook=None) -> Optional[dict]:
        h = self.region.struct_at(0, XCAckHeader)
        st1 = h.slot_state
        if st1 != SLOT_READY:
            return None
        g1 = h.generation
        seq = h.result_seq
        count = h.item_count
        if count < 0 or count > MAX_BATCH_TICKETS:
            return None
        if hook:
            hook(self.region)
        used = ctypes.sizeof(XCAckHeader) + count * ctypes.sizeof(XCAckItem)
        snap = self.region.snapshot(used)
        st2 = h.slot_state
        g2 = h.generation
        if st1 != st2 or g1 != g2:
            raise TornRead(f"slot_state {st1}->{st2}, generation {g1}->{g2}")
        b = bytearray(snap)
        so = _field_off(XCAckHeader, "slot_state")
        b[so:so + 4] = b"\x00\x00\x00\x00"
        co = _field_off(XCAckHeader, "checksum")
        b[co:co + 8] = b"\x00" * 8
        if _to_i64(fnv1a64(bytes(b))) != h.checksum:
            raise ChecksumMismatch("ack checksum mismatch")
        if seq <= self._last_result_seq:
            raise StaleResult(f"result_seq {seq} <= last {self._last_result_seq}")
        self._last_result_seq = seq
        hh = ctypes.cast(ctypes.create_string_buffer(bytes(snap[:ctypes.sizeof(XCAckHeader)])),
                         ctypes.POINTER(XCAckHeader)).contents
        items = []
        for i in range(count):
            off = ctypes.sizeof(XCAckHeader) + i * ctypes.sizeof(XCAckItem)
            it = ctypes.cast(ctypes.create_string_buffer(
                bytes(snap[off:off + ctypes.sizeof(XCAckItem)])),
                ctypes.POINTER(XCAckItem)).contents
            items.append({
                "position_ticket": _to_u64(it.position_ticket),
                "position_identifier": _to_u64(it.position_identifier),
                "lease_version": _to_u64(it.lease_version),
                "grant_seq": _to_u64(it.grant_seq),
                "fence_epoch_checked": _to_u64(it.fence_epoch_checked),
                "submit_intent_state": it.submit_intent_state,
                "call_attempted": it.call_attempted,
                "submit_retcode": it.submit_retcode,
                "submit_result": it.submit_result,
                "deal_count": it.deal_count,
                "closed_volume_units": it.closed_volume_units,
                "remaining_volume_units": it.remaining_volume_units,
                "client_intent_id": _get_uchar_array(it.client_intent_id),
                "terminal_request_id": _to_u64(it.terminal_request_id),
            })
        return {
            "generation": g1,
            "result_seq": seq,
            "ack_type": hh.ack_type,
            "batch_id_len": hh.batch_id_len,
            "batch_id": _get_uchar_array(hh.batch_id),
            "item_count": count,
            "created_at_ms": hh.created_at_ms,
            "items": items,
        }


class BatchChannel:
    """把三块专用对象组装成一对命令写/读 + ACK 写/读通道。"""

    def __init__(self, backend: ShmBackend):
        self.backend = backend
        cmd_size = ctypes.sizeof(XCBatchHeader) + ctypes.sizeof(XCBatchTicket) * MAX_BATCH_TICKETS
        ack_size = ctypes.sizeof(XCAckHeader) + ctypes.sizeof(XCAckItem) * MAX_BATCH_TICKETS
        self.cmd_region = backend.open_mapping(MAP_CMD_NAME, cmd_size, True)
        self.ack_region = backend.open_mapping(MAP_ACK_NAME, ack_size, True)
        self.event = backend.open_event(EVENT_BATCH_NAME, True)
        if not self.cmd_region or not self.ack_region or not self.event:
            raise ShmError("无法打开批次共享内存映射/事件对象")
        self.cmd_writer = CommandWriter(backend, self.cmd_region, self.event)
        self.cmd_reader = CommandReader(self.cmd_region)
        self.ack_writer = AckWriter(backend, self.ack_region, self.event)
        self.ack_reader = AckReader(self.ack_region)

    @staticmethod
    def names() -> dict:
        return {"cmd": MAP_CMD_NAME, "ack": MAP_ACK_NAME, "event": EVENT_BATCH_NAME}
