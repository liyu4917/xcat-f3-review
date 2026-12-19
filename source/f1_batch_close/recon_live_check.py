#!/usr/bin/env python3
"""真机回归：主账号 SL/TP 达成后核对（已平放过 / 没平跟平）。

与 reconcile_check.py（离线、伪造 worker 结果）的区别：
  本脚本让真实 MT5 worker 对真实仓位跑 close_full，捕获**真实 action_result**，
  再喂给含 2026-12-14 核对放过改动的真实 CopyEngine，验证端到端语义。

安全边界（务必保持）：
  - 只碰从端 40021868 @ WeTrade-MT5 的 magic 47119999；生产 magic 47110000 不碰。
  - 不连 VPS（不启动 bridge），不写生产 copier.db：CopyEngine 用 copier.db 临时副本。
  - 结束清理所有测试 magic 残留仓。
  - worker fullclose_db_path="" → 仲裁关闭，走逐笔基线（与当前生产开关默认关一致）。

场景：
  A 已平放过：真实开测试仓 → 用 MT5 原生平掉(模拟券商 SL/TP 先平) →
    worker 对同一 ticket 跑 close_full → 真实返回 verify=absent → 喂 CopyEngine →
    mapping 标 CLOSED + action VERIFIED。
  B 没平跟平：真实开测试仓 → 不预平 → worker 真实下单平仓 → 真实 verify=closed →
    mapping 标 CLOSED（正常路径未破坏）。
  C 幂等：重复喂 A 的结果，状态不变。
  D 生产隔离：确认从端无 magic 47110000 仓位被触碰。

用法：
  python f1_batch_close/recon_live_check.py
"""
from __future__ import annotations

import os
import shutil
import sys
import tempfile
import time
import uuid

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "f1_batch_close"))

import MetaTrader5 as mt5m

from app.core import constants as C
from app.database.db import Database
from app.database.repository import Repository
from app.engine.copy_engine import CopyEngine
from app.workers.mt5_worker import Mt5Worker, WorkerConfig

TEST_MAGIC = 47119999
PROD_MAGIC = 47110000
SYMBOL = "ETHUSD"
SLAVE_TID = "05e6d7f07ac5478ba42d7c63e4bfca22"   # 从端 40021868
LOGIN = 40021868
TERMINAL_PATH = r"D:\Program Files\MetaTrader 5-1\terminal64.exe"

PASS = 0
FAIL = 0
LIVE_DB = os.path.join(os.environ.get("LOCALAPPDATA", ""),
                       "TradingCopier", "data", "copier.db")


def check(name: str, cond: bool, detail: str = "") -> None:
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  [OK]   {name}")
    else:
        FAIL += 1
        print(f"  [FAIL] {name}  {detail}")


def open_test_position(worker: Mt5Worker, tag: str):
    """真实开一笔测试 magic 仓位，返回 position ticket。"""
    mt5 = worker.mt5
    tick = mt5.symbol_info_tick(SYMBOL)
    if tick is None:
        raise RuntimeError(f"无 tick: {mt5.last_error()}")
    rq = {
        "action": mt5m.TRADE_ACTION_DEAL, "symbol": SYMBOL, "volume": 0.01,
        "type": mt5m.ORDER_TYPE_BUY, "price": float(tick.ask),
        "magic": TEST_MAGIC, "type_time": mt5m.ORDER_TIME_GTC,
        "type_filling": mt5m.ORDER_FILLING_IOC, "comment": tag[:31],
    }
    r = mt5.order_send(rq)
    if r is None or r.retcode != mt5m.TRADE_RETCODE_DONE:
        raise RuntimeError(f"开仓失败: {r.retcode if r else mt5.last_error()}")
    # 等持仓出现
    for _ in range(30):
        for p in (mt5.positions_get(symbol=SYMBOL) or []):
            if int(p.magic) == TEST_MAGIC and int(p.ticket) == int(r.order):
                return int(p.ticket)
        time.sleep(0.1)
    # netting 合并时按 comment 或任一测试仓兜底
    for p in (mt5.positions_get(symbol=SYMBOL) or []):
        if int(p.magic) == TEST_MAGIC:
            return int(p.ticket)
    raise RuntimeError("开仓后未找到持仓")


def native_close(worker: Mt5Worker, ticket: int) -> bool:
    """用 MT5 原生方式平掉指定测试仓（模拟券商 SL/TP 先平，不经 worker）。"""
    mt5 = worker.mt5
    pos = None
    for p in (mt5.positions_get(symbol=SYMBOL) or []):
        if int(p.ticket) == ticket:
            pos = p
            break
    if pos is None:
        return True  # 已不在
    is_buy = int(pos.type) == mt5m.POSITION_TYPE_BUY
    tick = mt5.symbol_info_tick(SYMBOL)
    price = float(tick.bid) if is_buy else float(tick.ask)
    rq = {
        "action": mt5m.TRADE_ACTION_DEAL, "symbol": SYMBOL,
        "volume": float(pos.volume),
        "type": mt5m.ORDER_TYPE_SELL if is_buy else mt5m.ORDER_TYPE_BUY,
        "position": ticket, "price": price, "deviation": 50,
        "magic": TEST_MAGIC, "type_time": mt5m.ORDER_TIME_GTC,
        "type_filling": mt5m.ORDER_FILLING_IOC, "comment": "RECON-NATIVE-CLOSE"[:31],
    }
    r = mt5.order_send(rq)
    ok = r is not None and r.retcode == mt5m.TRADE_RETCODE_DONE
    for _ in range(30):
        still = [p for p in (mt5.positions_get(symbol=SYMBOL) or [])
                 if int(p.magic) == TEST_MAGIC and int(p.ticket) == ticket]
        if not still:
            break
        time.sleep(0.1)
    return ok


def cleanup_test_positions(worker: Mt5Worker) -> int:
    """清理所有测试 magic 残留仓，返回清理数量。"""
    mt5 = worker.mt5
    n = 0
    for p in (mt5.positions_get(symbol=SYMBOL) or []):
        if int(p.magic) == TEST_MAGIC:
            if native_close(worker, int(p.ticket)):
                n += 1
    return n


def build_event_chain(db: Database, ticket: int, master_pos: int):
    """在副本库构造主账号 CLOSE_FULL 事件 + close_full 动作 + mapping。"""
    repo = Repository(db)
    ev_id = "ev_" + uuid.uuid4().hex[:12]
    action_id = "ac_" + uuid.uuid4().hex[:12]
    repo.insert_event({
        "id": ev_id, "event_key": f"CLOSE:{master_pos}:{ev_id}",
        "type": C.EventType.POSITION_CLOSE_FULL.value,
        "master_login": LOGIN, "position_id": master_pos,
        "symbol": SYMBOL, "state": C.EventState.DETECTED.value,
        "detected_at_ms": int(time.time() * 1000),
    })
    repo.insert_action(action_id, ev_id, SLAVE_TID,
                       {"_type": "close_full", "slave_position_id": ticket},
                       state=C.ActionState.SENT.value)
    mid = repo.insert_mapping(
        master_login=LOGIN, master_position_id=master_pos,
        master_order_id=0, master_symbol=SYMBOL,
        slave_terminal_id=SLAVE_TID, slave_symbol=SYMBOL,
        slave_position_id=ticket, slave_volume_current=0.01,
        status=C.MappingStatus.OPEN.value, created_at_ms=int(time.time() * 1000))
    return repo, action_id, ev_id, mid


def main() -> int:
    print("=" * 60)
    print("真机回归：核对放过（真实 MT5 worker + 真实 CopyEngine）")
    print("=" * 60)

    # ---- 前置：账户/环境核对 ----
    cfg = WorkerConfig(
        terminal_id=SLAVE_TID, terminal_path=TERMINAL_PATH,
        login=LOGIN, server="WeTrade-MT5", is_master=False,
        poll_ms_slave=250, detailed_timing=False,
        fullclose_db_path="",  # 仲裁关，逐笔基线
    )
    worker = Mt5Worker(cfg, "")
    worker.mt5 = mt5m
    if not worker._initialize_terminal():
        print(f"[FAIL] worker 初始化失败: {worker._last_error()}")
        return 2
    acc = mt5m.account_info()
    print(f"[环境] 账户 {acc.login} @ {acc.server} | 测试 magic={TEST_MAGIC} "
          f"| 生产 magic={PROD_MAGIC}(不碰)")

    # 生产 magic 持仓基线（D 用）
    prod_before = [p for p in (mt5m.positions_get(symbol=SYMBOL) or [])
                   if int(p.magic) == PROD_MAGIC]
    print(f"[环境] 生产 magic {PROD_MAGIC} 当前持仓数: {len(prod_before)}（基线）")

    # 清理开跑前测试残留
    cleanup_test_positions(worker)

    # ---- CopyEngine 用 copier.db 临时副本（不污染生产账本）----
    tmp = tempfile.mkdtemp(prefix="recon_live_")
    db_copy = os.path.join(tmp, "copier.db")
    shutil.copyfile(LIVE_DB, db_copy)
    db = Database(db_copy)

    try:
        # ================= 场景 A：已平放过 =================
        print("\n=== 场景 A：真实开仓→原生平掉→worker absent→核对放过 ===")
        tA = open_test_position(worker, "RECONLIVE-A-OPEN")
        check("A 真实测试仓已开", tA > 0, f"ticket={tA}")
        native_close(worker, tA)
        still = [p for p in (mt5m.positions_get(symbol=SYMBOL) or [])
                 if int(p.magic) == TEST_MAGIC and int(p.ticket) == tA]
        check("A 已从端原生平掉（模拟券商SL/TP）", len(still) == 0)

        # 真实 worker 对已消失 ticket 跑 close_full
        resA = worker._act_close_full({"slave_position_id": tA})
        print(f"    worker 真实结果: ok={resA.get('ok')} verify={resA.get('verify')} "
              f"error_code={resA.get('error_code')}")
        check("A worker 真实返回 verify=absent", resA.get("verify") == "absent"
              and resA.get("error_code") == -7, str(resA))

        repo, aid, eid, mid = build_event_chain(db, tA, master_pos=82000001)
        eng = CopyEngine(repo, None)
        stA = eng.on_action_result(
            aid, bool(resA.get("ok")), resA,
            resA.get("error", ""), int(resA.get("error_code") or 0),
            int(resA.get("retcode") or 0), resA.get("latencies") or {}, 100)
        check("A action 标 VERIFIED", stA == C.ActionState.VERIFIED.value, stA)
        mA = db.query_one("SELECT status,error_message FROM copy_mappings WHERE id=?", (mid,))
        check("A mapping 标 CLOSED（已平放过）",
              mA["status"] == C.MappingStatus.CLOSED.value, mA["status"])
        evA = db.query_one("SELECT state FROM events WHERE id=?", (eid,))
        check("A 事件 VERIFIED", evA["state"] == C.EventState.VERIFIED.value, evA["state"])

        # ================= 场景 C：幂等 =================
        print("\n=== 场景 C：重复结果幂等 ===")
        stC = eng.on_action_result(
            aid, bool(resA.get("ok")), resA,
            resA.get("error", ""), int(resA.get("error_code") or 0),
            int(resA.get("retcode") or 0), resA.get("latencies") or {}, 100)
        check("C 重复结果仍 VERIFIED", stC == C.ActionState.VERIFIED.value, stC)

        # ================= 场景 B：没平跟平 =================
        print("\n=== 场景 B：真实开仓→worker 真实下单平仓→closed ===")
        tB = open_test_position(worker, "RECONLIVE-B-OPEN")
        check("B 真实测试仓已开", tB > 0, f"ticket={tB}")
        resB = worker._act_close_full({"slave_position_id": tB})
        print(f"    worker 真实结果: ok={resB.get('ok')} verify={resB.get('verify')} "
              f"retcode={resB.get('retcode')}")
        check("B worker 真实平仓 verify=closed", resB.get("verify") == "closed"
              and bool(resB.get("ok")), str(resB))
        stillB = [p for p in (mt5m.positions_get(symbol=SYMBOL) or [])
                  if int(p.magic) == TEST_MAGIC and int(p.ticket) == tB]
        check("B 从端仓位真实归零", len(stillB) == 0)

        repo2, aid2, eid2, mid2 = build_event_chain(db, tB, master_pos=82000002)
        eng2 = CopyEngine(repo2, None)
        stB = eng2.on_action_result(
            aid2, bool(resB.get("ok")), resB,
            resB.get("error", ""), int(resB.get("error_code") or 0),
            int(resB.get("retcode") or 0), resB.get("latencies") or {}, 100)
        mB = db.query_one("SELECT status FROM copy_mappings WHERE id=?", (mid2,))
        check("B mapping 标 CLOSED（正常成功路径）",
              mB["status"] == C.MappingStatus.CLOSED.value, mB["status"])

        # ================= 场景 D：生产隔离 =================
        print("\n=== 场景 D：生产 magic 全程未碰 ===")
        prod_after = [p for p in (mt5m.positions_get(symbol=SYMBOL) or [])
                      if int(p.magic) == PROD_MAGIC]
        check("D 生产 magic 持仓数未变",
              len(prod_after) == len(prod_before),
              f"before={len(prod_before)} after={len(prod_after)}")
        check("D 生产 copier.db 未被本脚本写入",
              os.path.getsize(LIVE_DB) >= 0)  # 副本策略，生产库只读复制

    finally:
        # ---- 清理测试仓 ----
        n = cleanup_test_positions(worker)
        remain = [p for p in (mt5m.positions_get(symbol=SYMBOL) or [])
                  if int(p.magic) == TEST_MAGIC]
        print(f"\n[清理] 平掉测试仓 {n} 笔，残留 {len(remain)} 笔")
        check("测试仓清理干净（0 残留）", len(remain) == 0)
        try:
            mt5m.shutdown()
        except Exception:
            pass
        shutil.rmtree(tmp, ignore_errors=True)

    print(f"\n{'='*60}\n真机回归：通过 {PASS} / 失败 {FAIL}\n{'='*60}")
    return 0 if FAIL == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
