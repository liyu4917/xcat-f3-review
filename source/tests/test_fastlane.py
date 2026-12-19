"""XCAT-Cross 快车道端到端测试 (无需 MT5/共享内存).

覆盖:
  1. 协议 round-trip / 校验
  2. WSS relay -> receiver 收事件 -> sink 收到 v18 格式事件 (真网络)
  3. 序号缺口检测
  4. 重复事件去重
  5. 延迟统计

运行: python -m pytest tests/test_fastlane.py -v
"""
from __future__ import annotations

import asyncio
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from cross.protocol import (  # noqa: E402
    EV_CLOSE, EV_MODIFY, EV_OPEN, KIND_ACK, KIND_EVENT, dumps, envelope,
    loads, make_event_key, to_v18_event, validate_event,
)
from cross.bridge import CrossReceiver, EventSink, ReceiverConfig  # noqa: E402


def mk_event(seq: int, et: str = EV_OPEN, pos: int = 123) -> dict:
    ev = {
        "type": et, "seq": seq, "deal_ticket": 9000 + seq,
        "position_id": pos, "volume": 0.1, "price": 2000.0 + seq,
        "sl": 0.0, "tp": 0.0, "side": "BUY", "symbol": "XAUUSD",
        "source_id": "VPS01", "created_at_ms": 1000 + seq,
    }
    ev["event_key"] = make_event_key(et, "VPS01", pos, seq)
    return ev


class CollectSink(EventSink):
    def __init__(self):
        self.events: list[dict] = []
        self.gaps: list[tuple[int, int]] = []
        self.conns: list[bool] = []

    def on_event(self, v18_event: dict) -> None:
        self.events.append(v18_event)

    def on_gap(self, expected: int, got: int) -> None:
        self.gaps.append((expected, got))

    def on_connection(self, connected: bool, info: str = "") -> None:
        self.conns.append(connected)


def test_protocol_roundtrip():
    ev = mk_event(1)
    assert validate_event(ev) is None
    env = envelope(KIND_EVENT, 1, "VPS01", token="t", event=ev)
    raw = dumps(env)
    back = loads(raw)
    assert back["kind"] == KIND_EVENT
    assert back["event"]["symbol"] == "XAUUSD"
    assert "sig" in back


def test_protocol_validation():
    bad = mk_event(1)
    bad["volume"] = 0
    assert validate_event(bad) is not None
    bad = mk_event(1)
    bad["side"] = "HOLD"
    assert validate_event(bad) is not None
    assert validate_event(mk_event(1, EV_CLOSE)) is None
    assert validate_event(mk_event(1, EV_MODIFY)) is None


def test_to_v18_event():
    v = to_v18_event(mk_event(7), master_login=555)
    assert v["event_key"] == "OPEN:VPS01:123:7"
    assert v["position_id"] == 123
    assert v["master_login"] == 555
    assert v["side"] == "BUY"


@pytest.mark.asyncio
async def test_receiver_events_and_gap():
    """模拟 relay 推 3 条事件 + 一个缺口 + 一条重复."""
    sink = CollectSink()
    cfg = ReceiverConfig(pause_on_gap=True)
    rx = CrossReceiver(cfg, sink)

    await rx._handle(envelope(KIND_ACK, 0, "relay", payload={"seq": 0}))
    assert rx.expected_seq == 1

    for s in (1, 2, 3):
        await rx._handle(envelope(KIND_EVENT, s, "VPS01",
                                  event=mk_event(s)))
    assert len(sink.events) == 3
    assert sink.events[0]["event_key"] == "OPEN:VPS01:123:1"

    # 缺口: 期望 4, 收到 6
    await rx._handle(envelope(KIND_EVENT, 6, "VPS01", event=mk_event(6)))
    assert sink.gaps == [(4, 6)]

    # 重复 seq=6
    await rx._handle(envelope(KIND_EVENT, 6, "VPS01", event=mk_event(6)))
    assert len(sink.events) == 4  # 没增加

    stats = rx.stats()
    assert stats["received"] == 4
    assert stats["avg_latency_ms"] >= 0


@pytest.mark.asyncio
async def test_wss_end_to_end():
    """真 WSS: 起一个临时 server, receiver 连接并收事件."""
    try:
        from websockets.asyncio.server import serve as _serve
        from websockets.asyncio.client import connect as _connect
    except ImportError:
        from websockets.server import serve as _serve
        from websockets.client import connect as _connect

    sink = CollectSink()
    events = [mk_event(1), mk_event(2, EV_MODIFY)]

    async def handler(ws):
        # 先回 ACK
        await ws.send(dumps(envelope(KIND_ACK, 0, "relay", payload={"seq": 0})))
        for i, ev in enumerate(events, 1):
            await ws.send(dumps(envelope(KIND_EVENT, i, "VPS01", event=ev)))
        await asyncio.sleep(0.5)

    server = await _serve(handler, "127.0.0.1", 18766)
    cfg = ReceiverConfig(url="ws://127.0.0.1:18766", reconnect_sec=0.2)
    rx = CrossReceiver(cfg, sink)
    task = asyncio.create_task(rx.run())
    await asyncio.sleep(0.8)
    rx.stop()
    task.cancel()
    try:
        await task
    except asyncio.CancelledError:
        pass
    server.close()
    await server.wait_closed()

    assert len(sink.events) >= 2, f"期望 >=2 条, 实际 {len(sink.events)}"
    assert sink.events[0]["event_key"] == "OPEN:VPS01:123:1"
    assert sink.conns and sink.conns[0] is True


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
