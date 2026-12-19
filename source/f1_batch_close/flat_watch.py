#!/usr/bin/env python3
"""全平计时监控：50ms 轮询从账号持仓 + 抓 CLOSE_FULL 事件时间戳。

与 receiver_live.py 并行运行，不改链路、不下单，只读。
输出 CSV: flat_watch_20261214.csv  (ts_ms, count, tickets, close_event_ms)
用于算 T0=首个 CLOSE_FULL 到达本地、T3=所有目标仓位归零、T3-T0。
"""
from __future__ import annotations

import os
import re
import sys
import time
import csv

import MetaTrader5 as mt5m

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
LOG = os.path.join(ROOT, "f1_batch_close", "receiver_live_round2_20261214.log")
OUT = os.path.join(ROOT, "f1_batch_close", "flat_watch_20261214.csv")
MAGIC = 47110000
SYMBOL = "XAUUSD"
PAT = re.compile(r"(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d,\d{3}).*收到事件 seq=(\d+) type=(POSITION_CLOSE_FULL|POSITION_OPEN)")


def close_events_from_log():
    """读日志里所有 CLOSE_FULL 的时间(ms, 本地墙钟)。"""
    out = []
    try:
        with open(LOG, encoding="utf-8", errors="ignore") as f:
            for line in f:
                m = PAT.search(line)
                if m and m.group(3) == "POSITION_CLOSE_FULL":
                    ts = time.strptime(m.group(1), "%Y-%m-%d %H:%M:%S,%f")
                    out.append(int(time.mktime(ts) * 1000) + int(m.group(1)[-3:]))
    except FileNotFoundError:
        pass
    return out


def main():
    if not mt5m.initialize():
        print("mt5 init fail", mt5m.last_error())
        return 2
    print(f"[flat-watch] 启动 | magic={MAGIC} {SYMBOL} | 输出={OUT}")
    print(f"[flat-watch] 监控日志={LOG}")
    rows = []
    t_start = time.time()
    last_count = -1
    try:
        with open(OUT, "w", newline="", encoding="utf-8") as f:
            w = csv.writer(f)
            w.writerow(["ts_ms", "count", "tickets", "close_event_max_ms"])
            while time.time() - t_start < 1800:  # 最多 30 分钟
                pos = mt5m.positions_get(symbol=SYMBOL) or []
                mine = [p for p in pos if int(p.magic) == MAGIC]
                ts_ms = int(time.time() * 1000)
                tickets = ",".join(str(int(p.ticket)) for p in mine)
                cev = close_events_from_log()
                ce_max = max(cev) if cev else 0
                w.writerow([ts_ms, len(mine), tickets, ce_max])
                f.flush()
                if len(mine) != last_count:
                    flag = " <<< FLAT" if len(mine) == 0 and last_count > 0 else ""
                    print(f"[{time.strftime('%H:%M:%S')}.{ts_ms%1000:03d}] "
                          f"持仓={len(mine)} (was {last_count}){flag}", flush=True)
                    last_count = len(mine)
                time.sleep(0.05)
    finally:
        mt5m.shutdown()
        print("[flat-watch] 已停止")


if __name__ == "__main__":
    sys.exit(main())
