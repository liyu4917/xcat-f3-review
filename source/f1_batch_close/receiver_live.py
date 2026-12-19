#!/usr/bin/env python3
"""VPS->本地 端到端验收 · 本地接收端（headless，无 UI）.

链路（除"主账号开仓"由用户在 VPS 侧操作外，全部真实）：
  VPS Sender EA -> relay 124.223.191.14:8766 -> 本脚本 bridge
  -> 真实 AppController(cross_mode) -> 真实 worker 进程 -> 从账号 40021868 MT5 真单

做什么：
  1. 启动真实 controller + 从账号 worker（连 D:\\Program Files\\MetaTrader 5-1）
  2. start_copying() 打开跟单引擎（initialize 会把 RUNNING 重置为 STOPPED，必须显式开）
  3. run_bridge() 连 VPS relay，收到事件直喂 controller
  4. 每 2 秒打印一次状态（账户持仓 / mapping / action / 链路延迟）
  5. Ctrl+C 优雅退出

安全边界：
  - 只连 VPS relay 收信号；不在本机开仓，开仓由 VPS 主账号触发。
  - 从账号 40021868 是 WeTrade Demo 测试账户；结束按 Ctrl+C 后手动清理测试仓。
  - 生产 magic 说明：worker 按真实跟单配置用 MAGIC_BASE=47110000 在【测试账户】上开仓；
    测试账户开跑前必须为 0 持仓（脚本会校验），确保不碰任何既有仓位。

用法：
  python f1_batch_close/receiver_live.py
"""
from __future__ import annotations

import os
import signal
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

import MetaTrader5 as mt5m

from app.controller import AppController
from app.logging_setup import setup_logging
from app.database.repository import default_data_dir
from cross.bridge import ReceiverConfig, run_bridge

SLAVE_LOGIN = 40021868
SYMBOL = "ETHUSD"           # VPS 侧请用本品种开仓（已配好品种映射）
EXPECTED_MAGIC = 47110000   # 真实跟单 magic（测试账户上使用）

_stop = False


def _on_sigint(signum, frame):
    global _stop
    _stop = True


def slave_positions():
    try:
        if not mt5m.initialize():
            return None, "mt5 init fail"
        pos = mt5m.positions_get() or []
        out = []
        for p in pos:
            out.append((int(p.ticket), p.symbol, int(p.magic),
                        int(p.type), float(p.volume)))
        acc = mt5m.account_info()
        mt5m.shutdown()
        return (out, f"login={acc.login}@{acc.server}" if acc else "no account"), None
    except Exception as e:
        try:
            mt5m.shutdown()
        except Exception:
            pass
        return None, str(e)


def main() -> int:
    signal.signal(signal.SIGINT, _on_sigint)

    data_dir = default_data_dir()
    log_path = setup_logging(data_dir, console=True, level="INFO")
    print(f"[receiver-live] 日志: {log_path}", flush=True)

    # --- 开跑前安全校验：从账号必须 0 持仓 ---
    pos_info, err = slave_positions()
    if err:
        print(f"[FATAL] 从账号检查失败: {err}", flush=True)
        return 2
    positions, acct_desc = pos_info
    print(f"[receiver-live] 从账号 {acct_desc} | 当前持仓 {len(positions)} 笔", flush=True)
    if positions:
        print("[FATAL] 从账号非 0 持仓，拒绝启动（避免与既有仓位混淆）。"
              "请先清理，或确认这些是可清理的测试仓。", flush=True)
        for p in positions:
            print("   ", p, flush=True)
        return 2

    # --- 真实 controller（cross_mode：远程 MASTER 不起本地 worker）---
    cfg = ReceiverConfig.load(os.path.join(ROOT, "receiver.json"))
    print(f"[receiver-live] relay={cfg.url} source={cfg.source_id} "
          f"master_login={cfg.master_login} master_tid={cfg.master_tid}", flush=True)

    controller = AppController(data_dir=data_dir)
    controller.cross_mode = True
    controller.initialize()
    controller.start_copying()
    print(f"[receiver-live] 引擎已启动: state={controller.engine_state}", flush=True)

    receiver = run_bridge(controller, cfg, master_tid=cfg.master_tid or None)
    print("[receiver-live] bridge 已连 VPS relay，等待主账号开仓信号…", flush=True)
    print("[receiver-live] 现在请到 VPS 主账号 40035931 上开仓。"
          f"用 {SYMBOL} 最小手数。Ctrl+C 退出。", flush=True)

    tick = 0
    try:
        while not _stop:
            time.sleep(2)
            tick += 1
            stats = receiver.stats()
            pos_info, err = slave_positions()
            n_pos = len(pos_info[0]) if pos_info else -1
            # 每 5 个 tick（10秒）打一次详细状态，其余打简报
            if tick % 5 == 0:
                print(f"[状态] connected={stats.get('connected')} "
                      f"received={stats.get('received')} "
                      f"avg_latency_ms={stats.get('avg_latency_ms')} "
                      f"从账号持仓={n_pos}", flush=True)
                if pos_info and pos_info[0]:
                    for p in pos_info[0]:
                        print(f"    POS ticket={p[0]} {p[1]} magic={p[2]} "
                              f"type={p[3]} vol={p[4]}", flush=True)
    finally:
        print("[receiver-live] 退出：停止引擎…", flush=True)
        try:
            controller.stop_copying()
        except Exception:
            pass
        try:
            controller.shutdown()
        except Exception:
            pass
        try:
            mt5m.shutdown()
        except Exception:
            pass

    print("[receiver-live] 已退出。请用清理脚本平掉测试仓。", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
