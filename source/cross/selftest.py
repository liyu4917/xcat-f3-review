"""XCAT-Cross 本地全链路自测 (无需 VPS / MT5 / EA).

用 ctypes 模拟 EA 写共享内存 -> 真实 relay 采集 -> WSS 推送 -> 真实 receiver
收事件 -> MockSink。验证快车道从"信号产生"到"送达内核入口"的完整链路,
并测量真实延迟 (同一台机器, 因此延迟 = 纯软件链路, 不含公网).

运行:
  python -m cross.selftest --n 20
"""
from __future__ import annotations

import argparse
import asyncio
import ctypes
import json
import logging
import statistics
import sys
import time
from ctypes import wintypes
from pathlib import Path

from cross.protocol import EV_OPEN, KIND_ACK, now_ms
from cross.bridge import CrossReceiver, EventSink, ReceiverConfig

log = logging.getLogger("cross.selftest")

MAP_NAME = "Global\\XCATCross_v1"
EVENT_NAME = "Global\\XCATCross_Event_v1"
MAX_SLOTS = 256


class Sink(EventSink):
    def __init__(self):
        self.events = []
        self.gaps = []
        self.conns = []
        self.times = []

    def on_event(self, v18_event):
        self.events.append(v18_event)
        self.times.append(now_ms())

    def on_gap(self, expected, got):
        self.gaps.append((expected, got))

    def on_connection(self, connected, info=""):
        self.conns.append((connected, info))


class FakeEA:
    """用 ctypes 扮演 EA: 创建共享内存 + 事件, Publish() 写事件并 SetEvent."""
    def __init__(self):
        from cross.relay import XCHeader, XCEvent
        self.H = XCHeader
        self.E = XCEvent
        self.k32 = ctypes.WinDLL("kernel32", use_last_error=True)
        self._api()
        size = ctypes.sizeof(XCHeader) + ctypes.sizeof(XCEvent) * MAX_SLOTS
        self.h = self.k32.CreateFileMappingW(-1, None, 0x04, 0, size, MAP_NAME)
        if not self.h:
            raise OSError(f"CreateFileMappingW failed: {ctypes.get_last_error()}")
        self.ptr = self.k32.MapViewOfFile(self.h, 0xF001F, 0, 0, 0)
        if not self.ptr:
            raise OSError("MapViewOfFile failed")
        self.evt = self.k32.CreateEventW(None, False, False, EVENT_NAME)
        hdr = ctypes.cast(self.ptr, ctypes.POINTER(XCHeader)).contents
        hdr.seq = 0
        hdr.write_pos = 0
        self.seq = 0
        log.info("FakeEA 共享内存就绪: %s", MAP_NAME)

    def _api(self):
        k = self.k32
        k.CreateFileMappingW.restype = wintypes.HANDLE
        k.CreateFileMappingW.argtypes = [wintypes.HANDLE, ctypes.c_void_p,
                                         wintypes.DWORD, wintypes.DWORD,
                                         wintypes.DWORD, wintypes.LPCWSTR]
        k.MapViewOfFile.restype = ctypes.c_void_p
        k.MapViewOfFile.argtypes = [wintypes.HANDLE, wintypes.DWORD,
                                    wintypes.DWORD, wintypes.DWORD, ctypes.c_size_t]
        k.CreateEventW.restype = wintypes.HANDLE
        k.CreateEventW.argtypes = [ctypes.c_void_p, wintypes.BOOL,
                                   wintypes.BOOL, wintypes.LPCWSTR]
        k.SetEvent.argtypes = [wintypes.HANDLE]
        k.SetEvent.restype = wintypes.BOOL
        k.UnmapViewOfFile.argtypes = [ctypes.c_void_p]
        k.CloseHandle.argtypes = [wintypes.HANDLE]

    def publish(self, seq, event_type=1, pos=700001, symbol="XAUUSD", side=0):
        self.seq = seq
        hdr = ctypes.cast(self.ptr, ctypes.POINTER(self.H)).contents
        ev = self.E()
        ev.seq = seq
        ev.event_type = event_type
        ev.deal_ticket = 900000 + seq
        ev.position_id = pos
        ev.volume = 0.01
        ev.price = 2000.0 + seq
        ev.sl = 0.0
        ev.tp = 0.0
        ev.created_at_ms = now_ms()
        ev.side = side
        ev.symbol = symbol.encode("ascii")[:31]
        ev.source_id = b"SELftest"
        hdr.seq = seq
        hdr.write_pos = seq
        hdr.masterBalance = 10000.0
        hdr.masterEquity = 10000.0
        hdr.count = min(seq, MAX_SLOTS)
        base = ctypes.addressof(hdr) + ctypes.sizeof(self.H)
        addr = base + ((seq - 1) % MAX_SLOTS) * ctypes.sizeof(self.E)
        ctypes.memmove(addr, ctypes.byref(ev), ctypes.sizeof(self.E))
        self.k32.SetEvent(self.evt)

    def close(self):
        if self.ptr:
            self.k32.UnmapViewOfFile(self.ptr)
        if self.h:
            self.k32.CloseHandle(self.h)
        if self.evt:
            self.k32.CloseHandle(self.evt)


async def run(n: int, port: int) -> int:
    from cross.relay import (RelayConfig, RelayServer, ShmReader,
                             MAP_NAME as RMAP, EVENT_NAME as REVT)
    from websockets.server import serve

    # 先建共享内存 (模拟 EA 已启动), relay 才能打开它
    fake = FakeEA()

    cfg = RelayConfig(host="127.0.0.1", port=port, token="selftest_token",
                      map_name=RMAP, event_name=REVT)
    relay = RelayServer(cfg)
    relay.reader = ShmReader(RMAP, REVT)  # 注入已就绪的 reader
    sink = Sink()
    rx = CrossReceiver(ReceiverConfig(
        url=f"ws://127.0.0.1:{port}", token="selftest_token",
        source_id="SELftest", reconnect_sec=0.2), sink)

    # 启动 relay 的后台循环 (采集 + 推送 + 心跳)
    loop = asyncio.get_running_loop()
    relay_tasks = [
        asyncio.create_task(relay._shm_loop()),
        asyncio.create_task(relay._publish_loop()),
        asyncio.create_task(relay._heartbeat_loop()),
    ]
    server = await serve(relay.handler, cfg.host, cfg.port)
    print(f"[自测] relay 监听 ws://127.0.0.1:{port}")

    rx_task = asyncio.create_task(rx.run())
    await asyncio.sleep(0.3)  # 等 receiver 完成 hello

    print(f"[自测] 注入 {n} 条事件 (模拟 EA 成交)...")
    t0 = now_ms()
    for i in range(1, n + 1):
        fake.publish(i)
        await asyncio.sleep(0.02)  # 20ms 间隔, 避免事件合并

    # 等所有事件送达
    deadline = time.time() + 5
    while len(sink.events) < n and time.time() < deadline:
        await asyncio.sleep(0.05)

    elapsed = now_ms() - t0
    fake.close()
    rx.stop()
    rx_task.cancel()
    try:
        await rx_task
    except asyncio.CancelledError:
        pass
    for t in relay_tasks:
        t.cancel()
    try:
        await asyncio.gather(*relay_tasks, return_exceptions=True)
    except Exception:
        pass
    server.close()
    await server.wait_closed()

    print("\n=== 自测结果 ===")
    print(f"  注入事件   : {n}")
    print(f"  收到事件   : {len(sink.events)}")
    print(f"  链路耗时   : {elapsed} ms")
    print(f"  连接状态   : {sink.conns}")
    print(f"  序号缺口   : {sink.gaps or '无'}")
    if sink.events:
        first = sink.events[0]
        print(f"  首条事件   : key={first.get('event_key')} "
              f"symbol={first.get('symbol')} side={first.get('side')}")
        v18keys = ["type", "event_key", "master_login", "position_id",
                   "symbol", "side", "volume", "detected_at_ms"]
        print(f"  v18字段    : {[k for k in v18keys if k in first]}")
    ok = (len(sink.events) == n and not sink.gaps and sink.conns
          and sink.conns[0][0] is True)
    print(f"\n  {'✅ 全链路通过' if ok else '❌ 链路异常, 请检查上面输出'}")
    return 0 if ok else 1


def main():
    ap = argparse.ArgumentParser(description="XCAT-Cross 本地全链路自测")
    ap.add_argument("--n", type=int, default=20)
    ap.add_argument("--port", type=int, default=18767)
    ap.add_argument("--verbose", action="store_true")
    args = ap.parse_args()
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.WARNING,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    if sys.platform != "win32":
        print("自测需要 Windows (共享内存)")
        return 2
    return asyncio.run(run(args.n, args.port))


if __name__ == "__main__":
    sys.exit(main())
