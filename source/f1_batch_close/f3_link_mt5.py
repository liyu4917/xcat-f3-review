# -*- coding: utf-8 -*-
"""
F3 联调 · 真机驱动（从端 MetaTrader 5-1 / 40021868）

前置：用户在从端图表挂 XCAT_F3_LinkExecutor.mq5
  - InpMagic=47119999（新测试 magic，与生产 47110000 / F5 的 47119999 隔离）
  - InpDryRun=true （先跑握手，不下单）；确认握手后再改 false 跑实单

两种模式：
  1) 默认 dry-run（零风险）：EA 真实参与共享内存握手（EXECUTE_BATCH/GRANT/
     CALL_AUTHORIZED/EMERGENCY），但 InpDryRun=true 使 OrderSendAsync 不执行。
     验证 MQL5 EA 与 Python worker 的 checksum/布局/generation/result_seq 双端一致。
  2) --live（真实下单）：必须显式 --terminal '<从端 terminal.exe 路径>'，
     且 mt5.initialize 后硬校验 login==40021868、server 含 WeTrade，否则拒绝运行。
     备仓用 InpMagic 测试仓，走完整两步授权后才平仓；deal 用独立 Python 交叉核验。

边界：不碰生产 magic 47110000；不碰快车道 v1；不合并 main；不部署。
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time

from f1_db import Database, Repo
from f1_handoff import new_uuid
from f2_shm_channel import WindowsBackend, BatchChannel
from f3_link import BatchLinkController, LinkTimeout, LinkError

SLAVE_TERMINAL = r"D:\Program Files\MetaTrader 5-1\terminal64.exe"
SLAVE_LOGIN = 40021868
# 与从端已挂载 EA 的 InpMagic 默认值一致（EA 只平 magic==InpMagic 的仓）。
# 若 EA 面板改了 InpMagic，这里必须同步改成同一个值，否则 EA 会因 magic 不匹配拒绝平仓。
LIVE_MAGIC = 47119999
SYMBOL = "ETHUSD"


def make_target(ticket, identifier, units=5, mapping_id=95):
    return {
        "ticket": ticket, "identifier": identifier, "mapping_id": mapping_id,
        "symbol": SYMBOL, "side": "SELL", "volume": units * 0.01,
        "step": 0.01, "units": units, "remaining_units": units, "snapshot_version": 1,
    }


def connect_slave(path: str):
    import MetaTrader5 as mt5
    if not mt5.initialize(path=path):
        raise RuntimeError(f"mt5.initialize({path}) 失败: {mt5.last_error()}")
    ai = mt5.account_info()
    if ai is None:
        mt5.shutdown()
        raise RuntimeError("无法读取账户信息")
    if int(ai.login) != SLAVE_LOGIN or "WeTrade" not in ai.server:
        mt5.shutdown()
        raise RuntimeError(f"拒绝：当前账户 {ai.login}@{ai.server} 非从端 {SLAVE_LOGIN}@WeTrade")
    return mt5, ai


def prepare_positions(mt5, n: int) -> list[dict]:
    """在测试 magic 上开 n 笔仓，返回 [{ticket, identifier, symbol, side, volume}]。"""
    import MetaTrader5 as mt5m
    # 先清理测试仓
    for p in mt5.positions_get(symbol=SYMBOL) or []:
        if int(p.magic) == LIVE_MAGIC:
            rq = {
                "action": mt5.TRADE_ACTION_DEAL, "symbol": SYMBOL,
                "volume": p.volume, "type": mt5.ORDER_TYPE_BUY if p.type == mt5.POSITION_TYPE_SELL else mt5.ORDER_TYPE_SELL,
                "position": p.ticket, "magic": LIVE_MAGIC, "type_time": mt5.ORDER_TIME_GTC,
                "type_filling": mt5.ORDER_FILLING_IOC, "comment": "F3LINK-CLEAN",
            }
            mt5.order_send(rq)
    targets = []
    for i in range(n):
        price = mt5.symbol_info_tick(SYMBOL).ask
        rq = {
            "action": mt5.TRADE_ACTION_DEAL, "symbol": SYMBOL, "volume": 0.01,
            "type": mt5.ORDER_TYPE_SELL if i % 2 == 0 else mt5.ORDER_TYPE_BUY,
            "price": price, "magic": LIVE_MAGIC, "type_time": mt5.ORDER_TIME_GTC,
            "type_filling": mt5.ORDER_FILLING_IOC, "comment": "F3LINK-OPEN",
        }
        r = mt5.order_send(rq)
        if r is None or r.retcode != mt5.TRADE_RETCODE_DONE:
            raise RuntimeError(f"备仓 #{i} 失败: {r.retcode if r else mt5.last_error()}")
        # 等持仓出现
        pos = None
        for _ in range(20):
            for p in mt5.positions_get(symbol=SYMBOL) or []:
                if int(p.magic) == LIVE_MAGIC and int(p.ticket) == r.order:
                    pos = p
                    break
            if pos:
                break
            time.sleep(0.1)
        if pos is None:
            # 用 deal 反查 position_id
            for p in mt5.positions_get(symbol=SYMBOL) or []:
                if int(p.magic) == LIVE_MAGIC:
                    pos = p
                    break
        if pos is None:
            raise RuntimeError(f"备仓 #{i} 未找到持仓")
        targets.append(make_target(pos.ticket, pos.ticket, units=1, mapping_id=95+i))
    return targets


def verify_deals(mt5, magic, batch_start_ms, expected, position_tickets=None) -> dict:
    import datetime
    # MT5 Python API 的 history_deals_get 只接受 datetime 或秒级;
    # 直接传毫秒整数会 OverflowError(int too large to convert to C long)。
    # 关键: MT5 终端时钟可能比本机快数小时, 不能用本机 time.time() 当窗口上界,
    #       否则真实成交(终端时间戳)被排除 -> 误判 deal=0。窗口放宽到 [now-10m, now+3h],
    #       再按 magic + 出金 entry + 目标 position_id 精确过滤, 完全不依赖时钟对齐。
    dt_from = datetime.datetime.fromtimestamp((batch_start_ms - 600000) / 1000.0)
    dt_to = datetime.datetime.fromtimestamp((int(time.time() * 1000) + 3 * 3600 * 1000) / 1000.0)
    deals = mt5.history_deals_get(dt_from, dt_to) or []
    tset = set(int(x) for x in (position_tickets or []))
    mine = [d for d in deals if int(d.magic) == magic and
            d.entry in (mt5.DEAL_ENTRY_OUT, mt5.DEAL_ENTRY_INOUT) and
            (not tset or int(d.position_id) in tset)]
    t2 = (max(d.time_msc for d in mine) - min(d.time_msc for d in mine)) if len(mine) > 1 else 0
    return {"deals": len(mine), "expected": expected, "t2_ms": t2,
            "tickets": [d.ticket for d in mine]}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--live", action="store_true", help="真实下单（否则 dry-run 只验握手）")
    ap.add_argument("--terminal", default=SLAVE_TERMINAL, help="从端 terminal.exe 路径（--live 必填校验）")
    ap.add_argument("--count", type=int, default=3, help="批次数（默认 3）")
    ap.add_argument("--out", default=os.path.join(os.path.dirname(__file__), "f3_link_mt5_results.json"))
    args = ap.parse_args()

    out = {"mode": "live" if args.live else "dry-run", "count": args.count, "pass": False}
    mt5 = None
    try:
        if args.live:
            mt5, ai = connect_slave(args.terminal)
            print(f"从端已连接: {ai.login}@{ai.server}")
            targets = prepare_positions(mt5, args.count)
            print(f"备仓完成: {len(targets)} 笔 magic={LIVE_MAGIC}")
        else:
            # dry-run 用占位 ticket（EA 不下单，只走握手）
            targets = [make_target(700000 + i, 800000 + i, units=1) for i in range(args.count)]
            print(f"dry-run 占位票据 {len(targets)} 笔（不下单，只验共享内存握手）")

        backend = WindowsBackend()
        ch = BatchChannel(backend)
        db = Database(":memory:")
        repo = Repo(db)
        tid = "TERM-F3-MT5"
        repo.ensure_fence(tid)
        batch = "f3-mt5-" + str(int(time.time()))
        ctrl = BatchLinkController(ch, db, repo, batch, tid, new_uuid(), targets)

        print("\n--- worker 状态机（等真机 EA 应答，最多 8s/步）---")
        ctrl.prepare();                          print("  [OK] prepare(DB 仲裁)")
        ctrl.send_execute_and_collect_intents(); print("  [OK] EXECUTE_BATCH → ACK_PERSISTED（真机 EA）")
        ctrl.commit_and_grant();                 print("  [OK] commit + GRANT（真机 EA）")
        # 方案 C：EA 到临界点主动发 CALL_AUTH_REQUEST(11)，worker 收到后才在 DB 事务裁决调用权
        ctrl.two_step_authorize();               print("  [OK] EA临界点请求 → 请求后DB裁决调用权（方案C）")
        ack = ctrl.authorize_and_get_result();   print("  [OK] CALL_AUTHORIZED → ACK_RESULT（真机 EA）")

        out["ack_types"] = [a["ack_type"] for a in ctrl.result.acks]
        out["client_intent_ids"] = [ti.client_intent_id for ti in ctrl.result.intents]
        out["result_items"] = ack["items"]

        if args.live:
            # 独立交叉核验 deal
            start = int(time.time() * 1000) - 15000
            tks = [int(t["position_ticket"]) for t in targets]
            v = verify_deals(mt5, LIVE_MAGIC, start, len(targets), position_tickets=tks)
            out["deal_crosscheck"] = v
            print(f"\n  独立核验: deal={v['deals']}/{v['expected']} T2={v['t2_ms']}ms")
            # 清理测试仓
            for p in mt5.positions_get(symbol=SYMBOL) or []:
                if int(p.magic) == LIVE_MAGIC:
                    mt5.order_send({
                        "action": mt5.TRADE_ACTION_DEAL, "symbol": SYMBOL,
                        "volume": p.volume,
                        "type": mt5.ORDER_TYPE_BUY if p.type == mt5.POSITION_TYPE_SELL else mt5.ORDER_TYPE_SELL,
                        "position": p.ticket, "magic": LIVE_MAGIC, "type_time": mt5.ORDER_TIME_GTC,
                        "type_filling": mt5.ORDER_FILLING_IOC, "comment": "F3LINK-FINAL",
                    })
            # 方案 C：ACK 序列含 2(PERSISTED)/11(CALL_AUTH_REQUEST)/4(RESULT)；GRANTED(3)可能被 11 覆盖
            out["pass"] = ({2, 11, 4}.issubset(set(out["ack_types"]))
                           and v["deals"] >= v["expected"])
        else:
            # dry-run：EA 回的 terminal_request_id 应为 0（无真实下单）
            tris = [int(it.get("terminal_request_id", 0)) for it in ack["items"]]
            out["dry_run_request_ids"] = tris
            out["pass"] = {2, 11, 4}.issubset(set(out["ack_types"])) and all(t == 0 for t in tris)
            print(f"\n  dry-run terminal_request_id 全为 0（未下单）: {tris}")

        backend.close()
        db.close()
    except (LinkTimeout, LinkError, RuntimeError) as ex:
        out["error"] = f"{type(ex).__name__}: {ex}"
        print(f"\n[FAIL] {out['error']}")
    finally:
        if mt5 is not None:
            mt5.shutdown()

    with open(args.out, "w", encoding="utf-8") as f:
        json.dump(out, f, ensure_ascii=False, indent=2)
    print(f"\n判定: {'PASS' if out['pass'] else 'FAIL'}  结果: {args.out}")
    return 0 if out["pass"] else 2


if __name__ == "__main__":
    sys.exit(main())
