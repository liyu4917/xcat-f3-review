#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
开仓链路延迟探针（纯旁路 / 只读 / 不改产品代码 / 不改 EA / 不下单）。

目的
----
定位"VPS 主账号手动连开多笔，从账号停顿约 1 秒才成批跟上"到底卡在哪一段。
把一笔 OPEN 事件拆成三段延迟，精确区分"主账号开仓节奏"与"链路耗时"：

    主账号成交(created_at_ms, GetTickCount64)
        |-- T_sender : EA Publish 开销(通常 <1ms)
        v
    relay 收到并封装(ts_ms, relay 所在机墙钟)
        |-- T_relay  : 共享内存采集 -> WSS 发出
        v
    本地探针收到(本机墙钟)
        |-- T_net    : 公网 WSS 传输 + 本地调度
        v
    (从账号下单不在此探针范围，用 receiver 日志的 dispatched 对照)

由于 created_at_ms 是 VPS 的 GetTickCount64（开机毫秒），ts_ms 是 relay
机墙钟，本地时间是本机墙钟——三者时钟域不同，**绝对差不可直接相减**。
本探针改为打印每条的原始值 + 相邻事件的间隔（同一时钟域内相减是有效的）：

    - 相邻 ts_ms 间隔   = relay 连续发出两条的间隔（反映主账号真实开仓节奏）
    - 相邻本地到达间隔  = 本地连续收到两条的间隔
    - 两者之差          ≈ 链路抖动（若某条突然 +1000ms，疑似 relay 丢唤醒退化）

用法
----
  1) 先启动本探针（它作为第 2 个 WSS 客户端连 relay，不影响正在跑的 receiver）
       python f1_batch_close/open_latency_probe.py
  2) 看到 "已连接，开始采集" 后，到 VPS 主账号手动连开多笔（每笔间隔随意）
  3) 测完 Ctrl+C，探针打印汇总表并写 open_latency_<时间戳>.csv

  注意：relay 不补发历史事件，探针必须【先连上】再开仓。

选项
----
  --config  指定 receiver.json（默认仓库根目录的）
  --duration 秒数自动停止（默认 0 = 手动 Ctrl+C）
  --out     输出 csv 路径
"""

from __future__ import annotations

import argparse
import asyncio
import csv
import datetime as dt
import json
import os
import sys
import time
from pathlib import Path

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from cross.protocol import loads, envelope, dumps, KIND_EVENT, KIND_ACK, KIND_HEARTBEAT

WANT_TYPES = {"POSITION_OPEN", "POSITION_OPEN_INCREASE", "POSITION_VOLUME_INCREASE"}


def load_cfg(path: str) -> dict:
    p = Path(path)
    if not p.exists():
        raise SystemExit(f"配置文件不存在: {path}")
    # 优先走项目的透明解密（若配置被保护），失败回退明文
    try:
        from app.security import load_protected_config
        return load_protected_config(path)
    except Exception:
        return json.loads(p.read_text(encoding="utf-8"))


def fmt_local(ms: int) -> str:
    try:
        return dt.datetime.fromtimestamp(ms / 1000).strftime("%H:%M:%S.%f")[:-3]
    except Exception:
        return str(ms)


class Probe:
    def __init__(self, cfg: dict, out_path: str):
        self.url = cfg.get("url", "ws://127.0.0.1:8766")
        self.token = cfg.get("token", "CHANGE_ME")
        self.source_id = "LATENCY_PROBE"  # 与真实 receiver 区分，互不干扰
        self.ping = float(cfg.get("ping_interval", 20.0))
        self.out_path = out_path
        self.rows: list[dict] = []
        self.prev_arrive: int | None = None
        self.prev_ts: int | None = None

    async def run(self, duration: float = 0.0):
        try:
            from websockets.asyncio.client import connect
        except ImportError:
            from websockets.client import connect

        started = time.monotonic()
        while True:
            if duration and (time.monotonic() - started) >= duration:
                break
            try:
                async with connect(
                    self.url, ping_interval=self.ping, open_timeout=10
                ) as ws:
                    hello = envelope("hello", 0, self.source_id,
                                     payload={"token": self.token})
                    await ws.send(dumps(hello))
                    print(f"[{fmt_local(int(time.time()*1000))}] 已连接 {self.url}，开始采集…",
                          flush=True)
                    print("  （relay 不补发历史事件，请现在到 VPS 主账号连开多笔）", flush=True)
                    print("-" * 108, flush=True)
                    self._print_header()

                    while True:
                        if duration and (time.monotonic() - started) >= duration:
                            return
                        # 带超时 recv：既收消息，又能周期性检查停止条件，
                        # 避免卡在 async for 里导致定时停止时多重连一次。
                        try:
                            raw = await asyncio.wait_for(ws.recv(), timeout=0.3)
                        except asyncio.TimeoutError:
                            continue
                        env = loads(raw)
                        if not env:
                            continue
                        kind = env.get("kind")
                        if kind == KIND_ACK:
                            print(f"  [ACK] baseline seq={env.get('seq')}", flush=True)
                            continue
                        if kind == KIND_HEARTBEAT:
                            continue
                        if kind != KIND_EVENT:
                            continue
                        ev = env.get("event") or {}
                        etype = str(ev.get("type") or "")
                        if etype not in WANT_TYPES:
                            continue
                        self._record(env, ev)
            except asyncio.CancelledError:
                break
            except Exception as exc:
                if duration and (time.monotonic() - started) >= duration:
                    break
                print(f"  连接断开: {exc}; 2s 后重连", flush=True)
                await asyncio.sleep(2.0)

    def _record(self, env: dict, ev: dict):
        arrive = int(time.time() * 1000)
        ts = int(env.get("ts_ms") or 0)            # relay 封装时刻（relay 机墙钟）
        created = int(ev.get("created_at_ms") or 0)  # Sender GetTickCount64（VPS 开机毫秒）
        seq = int(ev.get("seq") or 0)
        pos = int(ev.get("position_id") or 0)

        gap_arrive = (arrive - self.prev_arrive) if self.prev_arrive else None
        gap_ts = (ts - self.prev_ts) if (self.prev_ts and ts) else None
        # 链路抖动：relay 发出间隔 vs 本地到达间隔之差（同一量纲，可减）
        jitter = (gap_arrive - gap_ts) if (gap_arrive is not None and gap_ts is not None) else None

        flag = ""
        if jitter is not None and jitter >= 800:
            flag = "<<< 链路抖动 +%dms（疑似丢唤醒/超时退化）" % jitter

        row = {
            "seq": seq, "pos": pos, "type": ev.get("type"),
            "arrive_ms": arrive, "arrive_hm": fmt_local(arrive),
            "relay_ts_ms": ts, "sender_tick_ms": created,
            "gap_arrive_ms": gap_arrive, "gap_relay_ts_ms": gap_ts,
            "jitter_ms": jitter,
        }
        self.rows.append(row)
        self.prev_arrive = arrive
        self.prev_ts = ts or None

        print(f"  seq={seq:<5} {row['arrive_hm']}  "
              f"到达间隔={self._s(gap_arrive):>7}  "
              f"relay发出间隔={self._s(gap_ts):>7}  "
              f"抖动={self._s(jitter):>7}  {flag}", flush=True)

    @staticmethod
    def _s(v):
        return "-" if v is None else str(v)

    def _print_header(self):
        print(f"  {'seq':<6}{'本地到达':<14}{'到达间隔':<12}{'relay发出间隔':<16}{'抖动':<10}",
              flush=True)

    def save(self):
        if not self.rows:
            print("\n未采集到 OPEN 事件（确认探针先连上、且主账号有开仓）。", flush=True)
            return
        keys = ["seq", "pos", "type", "arrive_ms", "arrive_hm",
                "relay_ts_ms", "sender_tick_ms", "gap_arrive_ms",
                "gap_relay_ts_ms", "jitter_ms"]
        with open(self.out_path, "w", newline="", encoding="utf-8-sig") as f:
            w = csv.DictWriter(f, fieldnames=keys)
            w.writeheader()
            w.writerows(self.rows)

        jitters = [r["jitter_ms"] for r in self.rows if r["jitter_ms"] is not None]
        gaps = [r["gap_arrive_ms"] for r in self.rows if r["gap_arrive_ms"] is not None]
        print("-" * 108, flush=True)
        print(f"\n汇总（共 {len(self.rows)} 笔 OPEN）:", flush=True)
        if gaps:
            print(f"  到达间隔: 最小 {min(gaps)}ms / 最大 {max(gaps)}ms / "
                  f"平均 {sum(gaps)//len(gaps)}ms", flush=True)
        if jitters:
            spikes = [j for j in jitters if j >= 800]
            print(f"  链路抖动: 最大 {max(jitters)}ms / >=800ms 的尖峰 {len(spikes)} 次", flush=True)
            if spikes:
                print("  >> 有链路抖动尖峰：重点查 relay 事件唤醒（WAIT_TIMEOUT_MS=1000 退化）", flush=True)
            else:
                print("  >> 无链路抖动尖峰：'停顿'来自主账号开仓节奏本身，非链路攒批", flush=True)
        print(f"  明细已写入: {self.out_path}", flush=True)


def main():
    ap = argparse.ArgumentParser(description="开仓链路延迟旁路探针")
    ap.add_argument("--config", default=os.path.join(ROOT, "receiver.json"))
    ap.add_argument("--duration", type=float, default=0.0,
                    help="自动停止秒数；0=手动 Ctrl+C")
    ap.add_argument("--out", default="")
    args = ap.parse_args()

    out = args.out or os.path.join(
        os.path.dirname(os.path.abspath(__file__)),
        "open_latency_%s.csv" % dt.datetime.now().strftime("%Y%m%d_%H%M%S"))

    cfg = load_cfg(args.config)
    probe = Probe(cfg, out)

    async def amain():
        try:
            if args.duration:
                await probe.run(args.duration)
            else:
                task = asyncio.create_task(probe.run())
                try:
                    await task
                except KeyboardInterrupt:
                    task.cancel()
                    try:
                        await task
                    except asyncio.CancelledError:
                        pass
        finally:
            probe.save()

    try:
        asyncio.run(amain())
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
