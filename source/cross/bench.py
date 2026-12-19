"""XCAT-Cross 延迟基准测试: 测真实 WSS 链路的端到端延迟.

用法:
  1. VPS 启动 relay:   python -m cross.relay --config relay.json
  2. 本地运行基准:     python -m cross.bench --url ws://VPS_IP:8766 --token TOK --n 200

输出 P50/P95/P99 延迟, 用来验证"快车道"是否达标 (<100ms 跨公网).
"""
from __future__ import annotations

import argparse
import asyncio
import statistics
import time
from pathlib import Path

try:
    from websockets.asyncio.client import connect
except ImportError:
    from websockets.client import connect

from cross.protocol import (  # noqa: E402
    EV_OPEN, KIND_ACK, KIND_EVENT, dumps, envelope, loads, make_event_key, now_ms,
)


async def bench(url: str, token: str, n: int) -> None:
    latencies: list[float] = []
    async with connect(url, open_timeout=10) as ws:
        await ws.send(dumps(envelope("hello", 0, "BENCH", payload={"token": token})))
        ack = loads(await ws.recv())
        if not ack or ack.get("kind") != KIND_ACK:
            print("鉴权失败")
            return
        print(f"已连接 {url}, 开始测量 {n} 条事件...")

        # 注意: bench 无法直接触发 EA 成交, 这里测的是"注入事件 -> 收到"的
        # 传输延迟下限。真实成交延迟 = 此值 + EA 捕获延迟(~0ms) + 下单延迟.
        for i in range(1, n + 1):
            ev = {
                "type": EV_OPEN, "seq": i, "deal_ticket": i,
                "position_id": 999999, "volume": 0.01, "price": 1.0,
                "sl": 0.0, "tp": 0.0, "side": "BUY", "symbol": "BENCH",
                "source_id": "BENCH", "created_at_ms": now_ms(),
            }
            ev["event_key"] = make_event_key(EV_OPEN, "BENCH", 999999, i)
            t0 = now_ms()
            await ws.send(dumps(envelope(KIND_EVENT, i, "BENCH",
                                         token=token, event=ev)))
            # relay 会把事件原样广播回来
            raw = await asyncio.wait_for(ws.recv(), timeout=5)
            t1 = now_ms()
            msg = loads(raw)
            if msg and msg.get("kind") == KIND_EVENT:
                latencies.append(t1 - t0)
            if i % 50 == 0:
                print(f"  {i}/{n} 完成, 当前均值 {statistics.mean(latencies):.1f}ms")

    if not latencies:
        print("未收到事件")
        return
    s = sorted(latencies)
    def pct(p: float) -> float:
        return s[min(len(s) - 1, int(len(s) * p))]
    print("\n=== 传输延迟基准 (往返 RTT/2 ≈ 单程) ===")
    print(f"  样本数 : {len(latencies)}")
    print(f"  平均   : {statistics.mean(latencies):.2f} ms")
    print(f"  P50    : {pct(0.50):.2f} ms")
    print(f"  P95    : {pct(0.95):.2f} ms")
    print(f"  P99    : {pct(0.99):.2f} ms")
    print(f"  最小   : {min(latencies):.2f} ms")
    print(f"  最大   : {max(latencies):.2f} ms")
    print("\n说明: 此为 relay 广播往返延迟, 单程约为一半。")
    print("真实成交到下单 = 单程网络 + EA捕获(~0ms) + MT5下单(~5-20ms)")


def main() -> None:
    ap = argparse.ArgumentParser(description="XCAT-Cross 延迟基准")
    ap.add_argument("--url", default="ws://127.0.0.1:8766")
    ap.add_argument("--token", default="CHANGE_ME")
    ap.add_argument("--n", type=int, default=200)
    args = ap.parse_args()
    asyncio.run(bench(args.url, args.token, args.n))


if __name__ == "__main__":
    main()
