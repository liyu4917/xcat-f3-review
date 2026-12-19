# -*- coding: utf-8 -*-
"""
阶段3 · F3 并发全平性能全矩阵（旁路已验证链路 / GPT 方案C 最小侵入）

依据用户 2026-12-14 选择：先测并发性能，不走 daemon 自动接管链路。

测什么：
  用已验证的旁路驱动链（f3_link_mt5.py 同款 BatchLinkController 握手），
  在测试 magic 47119999 上开 N 笔仓，走完整 F3 三阶段握手 + OrderSendAsync 并发平，
  核验：deal 数 == N、目标持仓全部归零、四方一致。

性能口径（考核 T3-T0，不用成交跨度冒充全平完成）：
  T0 = 发出 EXECUTE_BATCH 前（common event 置位前）
  T1 = ACK_PERSISTED 收齐（获得执行权）
  T2 = ACK_RESULT 收齐（最后一笔提交完成 / OrderSendAsync 已发）
  T3 = 轮询确认所有目标 position_ticket 在 MT5 中已归零（真正全平完成）
  latency_ms = T3 - T0   ← 考核指标
  deal_span_ms 仅作参考，不作为全平延迟。

安全边界：
  - 只碰 magic 47119999；绝不碰生产 47110000。
  - 硬校验登录账户 40021868 + 服务器含 WeTrade。
  - 脚本启动前读 EA 实际 InpDryRun/InpMagic/state（MQL5/Logs），脚本意图与 EA
    实际模式三方校验；不一致一律拒绝，杜绝"脚本以为模拟、EA 真实下单"。
  - Live 必须显式 --authorize-live；不给此开关即使 EA 是 live 也拒绝运行。
  - 不靠 terminal_request_id 判成交：判据 = 握手ACK齐 + 目标持仓归零 + deal核验。
  - EA 冻结态（unknown=true / state!=IDLE）拒绝开跑；须先对账受控恢复，
    生产环境严禁用"清空 WAL 文件"解冻结（那只是测试隔离手段）。
  - 每轮结束清理测试 magic 残留仓；全流程不写 app_settings、不开仲裁开关。

用法：
  python f3_matrix_test.py --check                           # 只读预检（不下单）
  python f3_matrix_test.py --series 3 --dry-run              # dry-run（EA须为 dry）
  python f3_matrix_test.py --series 3,10,20,50 --authorize-live  # LIVE 全矩阵（显式授权）
"""
from __future__ import annotations

import argparse
import datetime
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
LIVE_MAGIC = 47119999
SYMBOL = "ETHUSD"
EVENT_NAME = r"Global\XCATCross_BatchEvent_v1"
MAP_CMD = r"Global\XCATCross_BatchCmd_v1"
MAP_ACK = r"Global\XCATCross_BatchAck_v1"


# ------------------------------------------------------------------ 预检
def read_ea_runtime_mode(terminal: str) -> dict:
    """从 MQL5/Logs 当日日志读 EA 启动行，拿到实际 InpDryRun/InpMagic/state/unknown。

    GPT P1(问题一)：脚本不能再假设自己的 --dry-run 等于 EA 的 InpDryRun。
    必须读 EA 实际运行模式；不一致直接拒绝，杜绝"脚本以为模拟、EA 真实下单"。
    返回 {ok, dry, magic, state, unknown, wal_restored, line}。
    """
    out = {"ok": False, "dry": None, "magic": None, "state": "",
           "unknown": None, "wal_restored": None, "line": ""}
    try:
        appdata = os.environ.get("APPDATA", "")
        # 从 terminal 路径反推 MT5 数据目录：AppData/Roaming/MetaQuotes/Terminal/<hash>
        base = os.path.join(appdata, "MetaQuotes", "Terminal") if appdata else ""
        logdir = None
        if base and os.path.isdir(base):
            # 找含 XCAT_F3_LinkExecutor.ex5 的终端数据目录
            for entry in os.listdir(base):
                cand = os.path.join(base, entry, "MQL5", "Logs")
                if os.path.isdir(cand):
                    logdir = cand  # 取最后一个含日志的（多终端时以最新为准，下面按 mtime 选）
            logs = []
            for entry in os.listdir(base):
                cand = os.path.join(base, entry, "MQL5", "Logs")
                if os.path.isdir(cand):
                    for f in os.listdir(cand):
                        if f.endswith(".log"):
                            fp = os.path.join(cand, f)
                            logs.append((os.path.getmtime(fp), fp))
            if logs:
                logdir = max(logs)[1]
        if not logdir:
            out["error"] = "no MQL5/Logs directory found"
            return out
        raw = open(logdir, "rb").read()
        try:
            text = raw.decode("utf-16-le")
        except UnicodeDecodeError:
            text = raw.decode("utf-8", errors="ignore")
        import re
        # 取最后一条启动行
        hits = [ln for ln in text.splitlines() if "F3LINK Executor 启动 OK" in ln]
        if not hits:
            out["error"] = "no F3LINK startup line in EA log"
            return out
        line = hits[-1]
        out["line"] = line.strip()[:240]
        m_dry = re.search(r"dry=(true|false)", line, re.I)
        m_magic = re.search(r"magic=(\d+)", line)
        m_state = re.search(r"state=(\w+)", line)
        m_unk = re.search(r"unknown=(true|false)", line, re.I)
        m_wal = re.search(r"walRestored=(\d+)", line)
        out["dry"] = bool(m_dry and m_dry.group(1).lower() == "true") if m_dry else None
        out["magic"] = int(m_magic.group(1)) if m_magic else None
        out["state"] = m_state.group(1) if m_state else ""
        out["unknown"] = (m_unk.group(1).lower() == "true") if m_unk else None
        out["wal_restored"] = int(m_wal.group(1)) if m_wal else None
        out["ok"] = out["dry"] is not None
        return out
    except Exception as ex:
        out["error"] = f"{type(ex).__name__}: {ex}"
        return out


def probe_shm() -> dict:
    """只读探测三块共享内存对象是否存在 = EA 是否已 OnInit 挂载。"""
    import ctypes
    from ctypes import wintypes
    k = ctypes.WinDLL("kernel32")
    k.OpenEventW.restype = wintypes.HANDLE
    k.OpenEventW.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.LPCWSTR]
    k.OpenFileMappingW.restype = wintypes.HANDLE
    k.OpenFileMappingW.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.LPCWSTR]
    EVENT_ALL_ACCESS = 0x1F0003
    FILE_MAP_ALL_ACCESS = 0xF001F  # 关键：FileMapping 不能用 EVENT_ALL_ACCESS
    out = {}
    for label, name, opener, access in (
        ("event", EVENT_NAME, k.OpenEventW, EVENT_ALL_ACCESS),
        ("cmd_map", MAP_CMD, k.OpenFileMappingW, FILE_MAP_ALL_ACCESS),
        ("ack_map", MAP_ACK, k.OpenFileMappingW, FILE_MAP_ALL_ACCESS),
    ):
        h = opener(access, False, name)
        ok = bool(h and h not in (0, wintypes.HANDLE(-1).value))
        out[label] = ok
        if ok:
            k.CloseHandle(wintypes.HANDLE(h))
    out["ea_mounted"] = all((out["event"], out["cmd_map"], out["ack_map"]))
    return out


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


def positions_of(mt5, magic: int):
    return [p for p in (mt5.positions_get(symbol=SYMBOL) or []) if int(p.magic) == magic]


def clear_positions(mt5, magic: int, comment_prefix="F3MAT-CLEAN"):
    import MetaTrader5 as mt5m
    n = 0
    for p in positions_of(mt5, magic):
        rq = {
            "action": mt5m.TRADE_ACTION_DEAL, "symbol": SYMBOL, "volume": p.volume,
            "type": mt5m.ORDER_TYPE_BUY if p.type == mt5m.POSITION_TYPE_SELL else mt5m.ORDER_TYPE_SELL,
            "position": p.ticket, "magic": magic, "type_time": mt5m.ORDER_TIME_GTC,
            "type_filling": mt5m.ORDER_FILLING_IOC, "comment": comment_prefix,
        }
        r = mt5m.order_send(rq)
        if r and r.retcode in (mt5m.TRADE_RETCODE_DONE, mt5m.TRADE_RETCODE_DONE_PARTIAL, 10036):
            n += 1
    return n


def prepare_positions(mt5, n: int, magic: int) -> list[dict]:
    """开 n 笔测试仓，返回 targets（side 取真实持仓方向，不硬编码）。"""
    import MetaTrader5 as mt5m
    clear_positions(mt5, magic)  # 先清残留，保证批内干净
    targets = []
    for i in range(n):
        tick = mt5m.symbol_info_tick(SYMBOL)
        if tick is None:
            raise RuntimeError(f"备仓 #{i} 无 tick: {mt5m.last_error()}")
        is_sell = (i % 2 == 0)
        price = tick.bid if is_sell else tick.ask
        rq = {
            "action": mt5m.TRADE_ACTION_DEAL, "symbol": SYMBOL, "volume": 0.01,
            "type": mt5m.ORDER_TYPE_SELL if is_sell else mt5m.ORDER_TYPE_BUY,
            "price": price, "magic": magic, "type_time": mt5m.ORDER_TIME_GTC,
            "type_filling": mt5m.ORDER_FILLING_IOC, "comment": f"F3MAT-OPEN-{i}",
        }
        r = mt5m.order_send(rq)
        if r is None or r.retcode != mt5m.TRADE_RETCODE_DONE:
            raise RuntimeError(f"备仓 #{i} 失败: {r.retcode if r else mt5m.last_error()}")
        # 等持仓出现（netting 下同 symbol 会合并，按 ticket 找新增）
        pos = None
        for _ in range(30):
            for p in positions_of(mt5, magic):
                if int(p.ticket) == int(r.order) or pos is None:
                    # 优先精确匹配 order；netting 合并时退而取任一测试仓
                    if int(p.ticket) == int(r.order):
                        pos = p
                        break
            if pos:
                break
            time.sleep(0.1)
        if pos is None:
            allp = positions_of(mt5, magic)
            if not allp:
                raise RuntimeError(f"备仓 #{i} 未找到持仓")
            pos = allp[-1]
        side = "SELL" if pos.type == mt5m.POSITION_TYPE_SELL else "BUY"
        targets.append({
            "ticket": int(pos.ticket), "identifier": int(pos.ticket), "mapping_id": 95 + i,
            "symbol": SYMBOL, "side": side, "volume": float(pos.volume), "step": 0.01,
            "units": 1, "remaining_units": 1, "snapshot_version": 1,
        })
    # netting 合并去重：同一 ticket 只留一条
    seen, uniq = set(), []
    for t in targets:
        if t["ticket"] not in seen:
            seen.add(t["ticket"])
            uniq.append(t)
    return uniq


def wait_closed(mt5, tickets: list[int], magic: int = LIVE_MAGIC, deadline_s=12.0) -> tuple[bool, float]:
    """轮询确认目标 ticket 全部归零。返回 (closed, 耗时秒 perf_counter口径)。"""
    tset = set(int(t) for t in tickets)
    t0 = time.perf_counter()
    while True:
        alive = [p for p in positions_of(mt5, magic) if int(p.ticket) in tset]
        if not alive:
            return True, time.perf_counter() - t0
        if time.perf_counter() - t0 > deadline_s:
            return False, time.perf_counter() - t0
        time.sleep(0.02)


def verify_deals(mt5, magic, batch_start_ms, expected, position_tickets=None) -> dict:
    """独立 deal 核验：大时间窗 + 按 magic/entry/position_id 过滤，规避终端时钟偏差。"""
    dt_from = datetime.datetime.fromtimestamp((batch_start_ms - 600000) / 1000.0)
    dt_to = datetime.datetime.fromtimestamp((int(time.time() * 1000) + 3 * 3600 * 1000) / 1000.0)
    deals = mt5.history_deals_get(dt_from, dt_to) or []
    tset = set(int(x) for x in (position_tickets or []))
    mine = [d for d in deals if int(d.magic) == magic and
            d.entry in (mt5.DEAL_ENTRY_OUT, mt5.DEAL_ENTRY_INOUT) and
            (not tset or int(d.position_id) in tset)]
    span = (max(d.time_msc for d in mine) - min(d.time_msc for d in mine)) if len(mine) > 1 else 0
    return {"deals": len(mine), "expected": expected, "deal_span_ms": span,
            "tickets": [int(d.ticket) for d in mine]}


# ------------------------------------------------------------------ 单批测试
def run_batch(mt5, n: int, dry_run: bool, magic: int) -> dict:
    row = {"count_req": n, "dry_run": dry_run, "pass": False}
    targets = prepare_positions(mt5, n, magic)
    row["count_actual"] = len(targets)
    tks = [t["ticket"] for t in targets]

    backend = WindowsBackend()
    ch = BatchChannel(backend)
    db = Database(":memory:")
    repo = Repo(db)
    tid = "TERM-F3-MT5"
    repo.ensure_fence(tid)
    batch = f"f3mat-{int(time.time()*1000)}-{n}"
    ctrl = BatchLinkController(ch, db, repo, batch, tid, new_uuid(), targets)

    try:
        # ---- T0：发出 EXECUTE_BATCH 前 ----
        t0 = time.perf_counter()
        ctrl.prepare()
        ctrl.send_execute_and_collect_intents()   # -> ACK_PERSISTED
        t1 = time.perf_counter()
        ctrl.commit_and_grant()                   # GRANT
        ctrl.two_step_authorize()                 # EA 临界点 CALL_AUTH_REQUEST -> 授权
        ack = ctrl.authorize_and_get_result()     # -> ACK_RESULT
        t2 = time.perf_counter()

        ack_types = [a["ack_type"] for a in ctrl.result.acks]
        row["ack_types"] = ack_types
        row["handshake_ok"] = {2, 11, 4}.issubset(set(ack_types))

        # 判据统一按 EA 实际行为（InpDryRun 由 EA 决定，脚本 --dry-run 只作标签）：
        # 无论标签如何，都用「握手协议齐 + 目标持仓归零 + deal 数达标」四方一致。
        # 注意：terminal_request_id 只是 EA 分配的请求号，live/dry 都非零，不能当成交判据。
        wall_start = int(time.time() * 1000) - 20000
        closed, wait_s = wait_closed(mt5, tks, magic=magic)
        t3 = time.perf_counter()
        row["all_closed"] = closed
        row["t3_t0_ms"] = round((t3 - t0) * 1000, 1)
        row["t2_t0_ms"] = round((t2 - t0) * 1000, 1)
        row["t1_t0_ms"] = round((t1 - t0) * 1000, 1)
        row["close_wait_ms"] = round(wait_s * 1000, 1)
        v = verify_deals(mt5, magic, wall_start, len(targets), position_tickets=tks)
        row["deal_crosscheck"] = v
        tris = [int(it.get("terminal_request_id", 0)) for it in ack.get("items", [])]
        row["terminal_request_ids"] = tris
        # 四方一致：握手协议齐 + 全仓归零 + deal 数达标
        row["pass"] = (row["handshake_ok"] and closed and v["deals"] >= len(targets))
    except (LinkTimeout, LinkError, RuntimeError) as ex:
        row["error"] = f"{type(ex).__name__}: {ex}"
    finally:
        backend.close()
        db.close()
    return row


# ------------------------------------------------------------------ main
def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--series", default="3,10,20,50", help="批大小逗号列表")
    ap.add_argument("--magic", type=int, default=LIVE_MAGIC)
    ap.add_argument("--terminal", default=SLAVE_TERMINAL)
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--authorize-live", action="store_true",
                    help="显式授权真实下单。不给此开关一律强制 dry-run（GPT P1：Live 不得因默认参数误触发）")
    ap.add_argument("--check", action="store_true", help="只做只读预检")
    args = ap.parse_args()

    # GPT P1：Live 必须显式授权，且脚本意图与 EA 实际 InpDryRun 必须一致。
    want_live = args.authorize_live and not args.dry_run
    effective_dry = not want_live  # 无显式授权 → 强制 dry-run
    report = {"mode": "dry-run" if effective_dry else "live",
              "authorize_live_flag": args.authorize_live,
              "magic": args.magic, "series": args.series, "pass": False,
              "perf_metric": "T3-T0 (all target positions verified closed)"}
    if args.authorize_live and args.dry_run:
        print("[FAIL] --authorize-live 与 --dry-run 互斥，拒绝执行（避免授权歧义）")
        report["error"] = "conflicting flags: --authorize-live and --dry-run"
        _dump(report, args)
        return 2

    # 预检1：共享内存（EA 是否挂载）
    shm = probe_shm()
    report["shm_probe"] = shm
    print(f"[预检] 共享内存: {shm}")
    if not shm["ea_mounted"]:
        print("[FAIL] 从端 EA 未挂载（三对象不全存在）。请在 XAUUSD 图表挂载新版 ex5 后重跑。")
        _dump(report, args)
        return 2

    # 预检2（GPT P1 问题一）：读 EA 实际 InpDryRun，与脚本意图三方校验
    ea = read_ea_runtime_mode(args.terminal)
    report["ea_runtime_mode"] = ea
    print(f"[预检] EA 运行模式: dry={ea.get('dry')} magic={ea.get('magic')} "
          f"state={ea.get('state')} unknown={ea.get('unknown')} walRestored={ea.get('wal_restored')}")
    if not ea.get("ok"):
        print(f"[FAIL] 无法读取 EA 实际运行模式: {ea.get('error')}。拒绝执行。")
        _dump(report, args)
        return 2
    # WAL 冻结态保护：unknown=true 或 state 非 IDLE → EA 会拒绝命令，跑也白跑
    if ea.get("unknown") is True or (ea.get("state") and ea.get("state") != "IDLE"):
        print(f"[FAIL] EA 处于冻结/未对账态 (state={ea.get('state')} unknown={ea.get('unknown')})。"
              f"禁止开跑；须先对账并受控恢复（禁止清空 WAL 文件解冻结）。")
        report["error"] = "EA frozen/unknown state - refuse to run"
        _dump(report, args)
        return 2
    # magic 一致性
    if ea.get("magic") not in (None, args.magic):
        print(f"[FAIL] EA magic={ea.get('magic')} 与脚本 --magic={args.magic} 不一致。拒绝。")
        report["error"] = "magic mismatch EA vs script"
        _dump(report, args)
        return 2
    # dry/live 一致性（仅实跑时校验；--check 只读不下单，不受此限）
    if not args.check:
        # EA dry=true 时即便授权 live 也拒绝（避免"脚本以为 live、EA 只回握手"白测）
        if not effective_dry and ea.get("dry") is True:
            print("[FAIL] 脚本请求 LIVE 但 EA InpDryRun=true（EA 只回握手不下单）。拒绝白测。")
            report["error"] = "LIVE requested but EA is dry-run"
            _dump(report, args)
            return 2
        # EA live 但脚本未授权 → 必须先给 --authorize-live，防止无授权误下单
        if effective_dry and ea.get("dry") is False:
            print("[FAIL] EA InpDryRun=false（会真实下单），但脚本未给 --authorize-live。"
                  "拒绝运行，防止 dry 标签下误下单。")
            report["error"] = "EA is LIVE but script not authorized"
            _dump(report, args)
            return 2
    # 账户一致性
    if ea.get("magic") is not None and args.magic != LIVE_MAGIC:
        print(f"[WARN] --magic={args.magic} 非默认测试 magic {LIVE_MAGIC}；确认这是测试账户。")

    mt5 = None
    try:
        mt5, ai = connect_slave(args.terminal)
        report["account"] = f"{ai.login}@{ai.server}"
        print(f"[预检] 从端账户: {report['account']}")
        # 检查是否有非测试 magic 的仓位（生产仓）——只报告不触碰
        all_pos = mt5.positions_get(symbol=SYMBOL) or []
        prod = [p for p in all_pos if int(p.magic) != args.magic]
        report["non_test_positions_on_symbol"] = [
            {"ticket": int(p.ticket), "magic": int(p.magic), "type": int(p.type),
             "volume": float(p.volume)} for p in prod]
        print(f"[预检] {SYMBOL} 非测试 magic 持仓数: {len(prod)}（脚本不会触碰）")

        if args.check:
            report["pass"] = shm["ea_mounted"]
            _dump(report, args)
            return 0 if report["pass"] else 2

        # 开跑前清理测试仓
        cleared = clear_positions(mt5, args.magic)
        print(f"[准备] 清理测试 magic 残留仓: {cleared} 笔")

        series = [int(x) for x in args.series.split(",") if x.strip()]
        results = []
        for n in series:
            print(f"\n===== 批次 N={n} ({'dry-run' if effective_dry else 'LIVE'}) =====")
            r = run_batch(mt5, n, effective_dry, args.magic)
            results.append(r)
            print(f"  count={r.get('count_req')} actual={r.get('count_actual')} "
                  f"ack={r.get('ack_types')} pass={r['pass']}")
            if not effective_dry:
                print(f"  T1-T0={r.get('t1_t0_ms')}ms  T2-T0={r.get('t2_t0_ms')}ms  "
                      f"T3-T0={r.get('t3_t0_ms')}ms  all_closed={r.get('all_closed')}  "
                      f"deals={r.get('deal_crosscheck',{}).get('deals')}/"
                      f"{r.get('deal_crosscheck',{}).get('expected')}")
            if r.get("error"):
                print(f"  ERROR: {r['error']}")
            # 每轮后清理残留
            clear_positions(mt5, args.magic, "F3MAT-POSTCLEAN")

        report["results"] = results
        report["pass"] = all(r["pass"] for r in results)
    except (RuntimeError, Exception) as ex:
        report["error"] = f"{type(ex).__name__}: {ex}"
        print(f"[FAIL] {report['error']}")
    finally:
        if mt5 is not None:
            mt5.shutdown()

    _dump(report, args)
    print(f"\n===== 全矩阵判定: {'PASS' if report['pass'] else 'FAIL'} =====")
    return 0 if report["pass"] else 2


def _dump(report: dict, args):
    out = os.path.join(os.path.dirname(__file__),
                       f"matrix_result_{'dry' if args.dry_run else 'live'}_{int(time.time())}.json")
    with open(out, "w", encoding="utf-8") as f:
        json.dump(report, f, ensure_ascii=False, indent=2)
    report["_out"] = out
    print(f"结果文件: {out}")


if __name__ == "__main__":
    sys.exit(main())
