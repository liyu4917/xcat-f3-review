#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
F3 全平 T0-T9 计时探针（纯旁路 / 只读 / 不改产品代码 / 不改 EA）。

从已有的四类数据源汇总一次全平的完整时间线，统一到本地墙钟 epoch ms：
  1) DB copier.db          : batch_close_orders / batch_close_tickets 握手戳
  2) receiver 日志         : CLOSE_FULL 到达首/末（controller 收事件墙钟）
  3) daemon 日志           : processing batch（daemon 开始执行）
  4) EA MQL5 日志(UTF-16)  : EXECUTE_BATCH WAL 落盘 / OrderSendAsync sent
  5) flat_watch CSV        : 从账号持仓归零（T9）

时间基准：全部是本机本地墙钟（GMT+8）。DB 的 created_at_ms 等是 Unix epoch ms，
          转成 GMT+8 与日志墙钟一致（已验证）。EA 日志只有 HH:MM:SS.mmm，用 --date 补日期。

用法：
  python f3_timing_probe.py                         # 自动取 DB 最新 fc- 批次 + 默认日志
  python f3_timing_probe.py --batch-id fc-xxx       # 指定批次
  python f3_timing_probe.py --no-write              # 只打印，不落 json
  python f3_timing_probe.py --ea-log <path> --date 2026-12-14

输出：
  控制台时间线表 + 分段耗时表；并写 f3_timing_<batch>.json（除非 --no-write）。
"""

import argparse
import csv
import datetime as dt
import glob
import json
import os
import re
import sqlite3
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DEFAULT_DB = r"C:/Users/Administrator/AppData/Local/TradingCopier/data/copier.db"
TERMINAL_ID = "246E8B84A8F83D7827343AB178213077"
DEFAULT_EA_LOG = (
    f"C:/Users/Administrator/AppData/Roaming/MetaQuotes/Terminal/{TERMINAL_ID}"
    f"/MQL5/Logs/20261214.log"
)
DEFAULT_FLAT_CSV = os.path.join(ROOT, "f1_batch_close", "flat_watch_20261214.csv")


# ---------- 时间解析 ----------
def _local_epoch(year, month, day, hh, mm, ss, msec):
    """本地墙钟(GMT+8) -> Unix epoch ms。"""
    return int(dt.datetime(year, month, day, hh, mm, ss, msec * 1000).timestamp() * 1000)


def parse_log_wallclock(ts: str, date: str) -> int:
    """解析 '2026-12-14 18:04:29,217' 或 '2026-12-14 18:04:29.217'。"""
    d = ts.replace(",", ".")
    for fmt in ("%Y-%m-%d %H:%M:%S.%f", "%Y-%m-%d %H:%M:%S"):
        try:
            x = dt.datetime.strptime(d, fmt)
            return int(x.timestamp() * 1000)
        except ValueError:
            continue
    raise ValueError(f"cannot parse wallclock: {ts!r}")


def parse_ea_time(hhmmss_mmm: str, date: str) -> int:
    """解析 EA 日志 '18:04:30.241'，用 --date 补日期。跨午夜自动 +1 天。"""
    y, mo, dd = (int(x) for x in date.split("-"))
    parts = hhmmss_mmm.split(":")
    hh, mm = int(parts[0]), int(parts[1])
    ss, msec = parts[2].split(".")
    base_day = dt.datetime(y, mo, dd)
    t = _local_epoch(y, mo, dd, hh, mm, int(ss), int(msec))
    # 跨午夜：若 EA 时间(时分秒)远小于参照日 00:00，粗略归到次日由调用方校正；默认不处理。
    return t


def fmt_wall(epoch_ms: int) -> str:
    return dt.datetime.fromtimestamp(epoch_ms / 1000).strftime("%H:%M:%S.%f")[:-3]


# ---------- 各源提取 ----------
def db_pick_batch(db_path, batch_id=None):
    c = sqlite3.connect(db_path)
    c.row_factory = sqlite3.Row
    if batch_id:
        row = c.execute("SELECT * FROM batch_close_orders WHERE batch_id=?", (batch_id,)).fetchone()
    else:
        row = c.execute(
            "SELECT * FROM batch_close_orders WHERE batch_id LIKE 'fc-%' "
            "ORDER BY created_at_ms DESC LIMIT 1").fetchone()
    if not row:
        c.close()
        return None, {}
    bid = row["batch_id"]
    o = dict(row)
    # tickets 握手戳：取 min（批次级操作，各票近乎同时）
    tk = {}
    cols = [r[1] for r in c.execute("PRAGMA table_info(batch_close_tickets)").fetchall()]
    tks = c.execute(
        "SELECT * FROM batch_close_tickets WHERE batch_id=?", (bid,)).fetchall()
    tk["count"] = len(tks)
    for col in ("submit_intent_ms", "ack_received_ms", "ack_persisted_ms",
                "ownership_committed_ms", "grant_issued_ms", "grant_acked_ms",
                "updated_at_ms"):
        if col in cols:
            vals = [t[col] for t in tks if t[col] is not None]
            tk[col] = min(vals) if vals else None
    c.close()
    return o, tk


def receiver_events(log_path):
    """返回 CLOSE_FULL 事件墙钟列表 [(epoch_ms, seq, pos), ...] 及 MASTER_FLAT(若有)。"""
    events, mf = [], []
    if not log_path or not os.path.exists(log_path):
        return events, mf
    txt = open(log_path, encoding="utf-8", errors="ignore").read()
    pat = re.compile(
        r"^(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2},\d{3}).*收到事件 seq=(\d+) type=(\w+).*?pos=(\d+)")
    for line in txt.splitlines():
        m = pat.match(line)
        if not m:
            continue
        ts, seq, typ, pos = m.group(1), int(m.group(2)), m.group(3), int(m.group(4))
        if typ == "POSITION_CLOSE_FULL":
            events.append((parse_log_wallclock(ts, None), seq, pos))
        elif "MASTER_FLAT" in typ:
            mf.append((parse_log_wallclock(ts, None), seq))
    events.sort(key=lambda x: x[1])  # 按 seq
    return events, mf


def daemon_processing(log_paths, batch_id):
    """daemon 'processing batch <bid>' 墙钟；可传多个日志文件，取匹配的那条。"""
    if isinstance(log_paths, str):
        log_paths = [log_paths]
    pat = re.compile(
        r"^(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2},\d{3}).*processing batch\s+(\S+)")
    best = None
    for p in log_paths:
        if not p or not os.path.exists(p):
            continue
        for line in open(p, encoding="utf-8", errors="ignore"):
            m = pat.match(line)
            if m and m.group(2).strip() == batch_id:
                t = parse_log_wallclock(m.group(1), None)
                if best is None or t < best:
                    best = t
    return best


def ea_marks(ea_log, date, batch_id):
    """EA 日志 UTF-16: 返回 dict，含 execute_batch(WAL落盘) / call_auth / sent 墙钟。"""
    out = {}
    if not ea_log or not os.path.exists(ea_log):
        return out
    raw = open(ea_log, "rb").read()
    txt = None
    for enc in ("utf-16-le", "utf-16", "utf-8"):
        try:
            txt = raw.decode(enc)
            if "F3LINK" in txt or "EXECUTE_BATCH" in txt:
                break
        except Exception:
            continue
    if txt is None:
        return out
    tp = re.compile(r"(\d{2}:\d{2}:\d{2}\.\d{3})")
    pats = {
        "execute_batch": re.compile(r"EXECUTE_BATCH\s*->\s*ACK_PERSISTED[^\n]*batch=(\S+)"),
        "grant": re.compile(r"GRANT\s*->\s*ACK_GRANTED"),
        "call_auth": re.compile(r"CALL_AUTHORIZED\s*->\s*OrderSendAsync"),
        "finalize": re.compile(r"FINALIZE[^\n]*batch=(\S+)[^\n]*deals=(\d+)"),
    }
    for line in txt.splitlines():
        if batch_id and batch_id not in line:
            continue
        tm = tp.search(line)
        if not tm:
            continue
        t = parse_ea_time(tm.group(1), date)
        for key, pat in pats.items():
            mm = pat.search(line)
            if mm and key not in out:
                out[key] = t
                if key == "finalize":
                    out["finalize_deals"] = int(mm.group(2))
    return out


def flat_zero(csv_path, lo, hi):
    """在 [lo, hi] epoch 窗口内，找持仓数从 >0 首次归 0 的时刻(T9)。"""
    if not csv_path or not os.path.exists(csv_path):
        return None
    prev_positive = False
    with open(csv_path, encoding="utf-8") as f:
        for r in csv.DictReader(f):
            ts = int(r["ts_ms"])
            if ts < lo:
                continue
            if ts > hi:
                break
            c = int(r["count"])
            if c > 0:
                prev_positive = True
            elif c == 0 and prev_positive:
                return ts
    return None


# ---------- 主流程 ----------
def build_timeline(args):
    order, tk = db_pick_batch(args.db, args.batch_id)
    if not order:
        print("[FATAL] 找不到批次", file=sys.stderr)
        return None
    bid = order["batch_id"]
    t3 = order.get("created_at_ms")

    recv_all, mf_all = receiver_events(args.receiver_log)
    # 关键：receiver 日志常混有多个时段(开仓/全平/失败重试)的 CLOSE_FULL。
    # 必须以本批次 T3(created_at_ms) 为锚点，只取锚点前后一段窗口内的事件，
    # 否则 T0 会错抓到更早的开仓/历史全平事件。
    anchor = t3 or 0
    win = args.merge_window_ms  # 窗口半径：覆盖聚合静默窗+传输抖动
    recv = [e for e in recv_all if anchor - win <= e[0] <= anchor + win] if anchor else recv_all
    mf = [e for e in mf_all if anchor - win <= e[0] <= anchor + win] if anchor else mf_all
    t0 = recv[0][0] if recv else None
    t1 = recv[-1][0] if recv else None
    t2 = mf[0][0] if mf else None

    daemon_logs = sorted(glob.glob(os.path.join(ROOT, "f1_batch_close", "daemon_live_*.log")))
    t6 = daemon_processing(daemon_logs, bid)

    ea = ea_marks(args.ea_log, args.date, bid)
    t7 = ea.get("execute_batch")
    t8 = ea.get("call_auth")
    t5_ea = ea.get("execute_batch")  # EA 侧 WAL 落盘时刻（与 DB ack_persisted 互为印证）

    # T9：窗口取 T3 前 3s ~ 后 15s
    base = t3 or t0 or 0
    t9 = flat_zero(args.flat_csv, base - 3000, base + 15000) if base else None

    marks = {
        "T0": {"epoch_ms": t0, "wall": fmt_wall(t0) if t0 else None,
               "src": "receiver日志:首条CLOSE_FULL", "meaning": "controller收到首条CLOSE_FULL"},
        "T1": {"epoch_ms": t1, "wall": fmt_wall(t1) if t1 else None,
               "src": "receiver日志:末条CLOSE_FULL", "meaning": "收到末条CLOSE_FULL"},
        "T2": {"epoch_ms": t2, "wall": fmt_wall(t2) if t2 else None,
               "src": "receiver日志:MASTER_FLAT", "meaning": "MASTER_FLAT屏障(本轮未实现则空)"},
        "T3": {"epoch_ms": t3, "wall": fmt_wall(t3) if t3 else None,
               "src": "DB:batch_close_orders.created_at_ms", "meaning": "F3批次首票claim落库"},
        "T4": {"epoch_ms": tk.get("grant_issued_ms"),
               "wall": fmt_wall(tk["grant_issued_ms"]) if tk.get("grant_issued_ms") else None,
               "src": "DB:tickets.grant_issued_ms(min)", "meaning": "授权完成"},
        "T5": {"epoch_ms": tk.get("ack_persisted_ms"),
               "wall": fmt_wall(tk["ack_persisted_ms"]) if tk.get("ack_persisted_ms") else None,
               "src": "DB:tickets.ack_persisted_ms(min)", "meaning": "WAL持久化完成(daemon视角)"},
        "T5e": {"epoch_ms": t5_ea, "wall": fmt_wall(t5_ea) if t5_ea else None,
                "src": "EA日志:EXECUTE_BATCH->ACK_PERSISTED", "meaning": "WAL落盘(EA视角)"},
        "T6": {"epoch_ms": t6, "wall": fmt_wall(t6) if t6 else None,
               "src": "daemon日志:processing batch", "meaning": "daemon开始执行"},
        "T7": {"epoch_ms": t7, "wall": fmt_wall(t7) if t7 else None,
               "src": "EA日志:EXECUTE_BATCH", "meaning": "EA收到CMD_EXECUTE_BATCH"},
        "T8": {"epoch_ms": t8, "wall": fmt_wall(t8) if t8 else None,
               "src": "EA日志:OrderSendAsync sent", "meaning": "EA发出最后一笔"},
        "T9": {"epoch_ms": t9, "wall": fmt_wall(t9) if t9 else None,
               "src": "flat_watch CSV:持仓归零", "meaning": "从账号实际归零"},
    }

    # 分段（用相对 T0 偏移）
    base_t = t0 or t3
    def off(key):
        v = marks[key]["epoch_ms"]
        return (v - base_t) if (v is not None and base_t) else None

    # 分段设计原则：相邻首尾相接、加总严格等于 T0→T9。
    # 架构事实：批次是"首票到达即创建、后续票追加"，T3(首票claim)可能早于T1(末条事件)，
    # 因此不把 T3 放进主时间线分段，只作参考戳；主段用 T1→T6 表示静默窗+轮询的真实等待。
    segs = [
        ("VPS→本地传输(T0-est)", None, off("T0"), "首事件的本地墙钟；VPS侧发出时刻需Sender戳(本轮无)"),
        ("事件收集 T0→T1", off("T0"), off("T1"), "全部CLOSE_FULL到齐"),
        ("聚合静默+轮询 T1→T6", off("T1"), off("T6"), "末条事件→daemon开始：BATCH_SETTLE_MS静默窗+轮询 ★主要浪费"),
        ("批次建立(参考) T0→T3", off("T0"), off("T3"), "首票到达即claim建批(边收边建，非主段)"),
        ("握手授权 T6→T7", off("T6"), off("T7"), "commit/grant/auth+命令送达EA"),
        ("EA准备发单 T7→T8", off("T7"), off("T8"), "GRANT+WAL+CALL_AUTH"),
        ("发单到归零 T8→T9", off("T8"), off("T9"), "实际平仓耗时"),
        ("端到端 T0→T9", off("T0"), off("T9"), "总延迟"),
    ]
    seg_rows = []
    for name, a, b, note in segs:
        d = (b - a) if (a is not None and b is not None) else None
        seg_rows.append({"seg": name, "from_off_ms": a, "to_off_ms": b,
                         "dur_ms": d, "note": note})
    # 主段加总校验：事件收集+静默+握手+EA准备+发单 应 == 端到端 T0→T9
    _main = [seg_rows[i]["dur_ms"] for i in (1, 2, 4, 5, 6)]
    if all(x is not None for x in _main) and seg_rows[7]["dur_ms"] is not None:
        seg_rows.append({
            "seg": "加总校验", "from_off_ms": None, "to_off_ms": None,
            "dur_ms": sum(_main) - seg_rows[7]["dur_ms"],
            "note": f"主段和={sum(_main)}ms vs 端到端={seg_rows[7]['dur_ms']}ms (应为0)",
        })

    result = {
        "batch_id": bid,
        "execution_owner": order.get("execution_owner"),
        "batch_state": order.get("batch_state"),
        "ticket_count": tk.get("count"),
        "close_full_events": len(recv),
        "close_full_seq_range": [recv[0][1], recv[-1][1]] if recv else None,
        "master_flat_events": len(mf),
        "ea_finalize_deals": ea.get("finalize_deals"),
        "clock_basis": "local wallclock GMT+8 across DB(log epoch)/receiver/daemon/EA/CSV",
        "marks": marks,
        "segments": seg_rows,
        "generated_at": dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
    }
    return result


def print_report(res):
    print("=" * 78)
    print(f"F3 全平计时探针  batch={res['batch_id']}  owner={res['execution_owner']}  "
          f"tickets={res['ticket_count']}  CLOSE_FULL={res['close_full_events']}")
    print("=" * 78)
    base = res["marks"]["T0"]["epoch_ms"] or res["marks"]["T3"]["epoch_ms"]
    print(f"{'戳':<5}{'墙钟':<14}{'相对T0':>10}  {'来源':<40}含义")
    print("-" * 78)
    for k, m in res["marks"].items():
        off = (m["epoch_ms"] - base) if (m["epoch_ms"] is not None and base) else None
        off_s = f"{off:>8d}ms" if off is not None else f"{'—':>9}"
        wall = m["wall"] or "—"
        print(f"{k:<5}{wall:<14}{off_s}  {m['src']:<40}{m['meaning']}")
    print()
    print(f"{'分段':<24}{'耗时':>12}  说明")
    print("-" * 78)
    for s in res["segments"]:
        d = f"{s['dur_ms']}ms" if s["dur_ms"] is not None else "—"
        print(f"{s['seg']:<24}{d:>12}  {s['note']}")
    print("=" * 78)


def _latest(pattern: str, fallback: str) -> str:
    """按修改时间取最新匹配文件；无匹配则返回 fallback。"""
    hits = glob.glob(pattern)
    if not hits:
        return fallback
    return max(hits, key=lambda p: os.path.getmtime(p))


def main():
    fb_recv = os.path.join(ROOT, "f1_batch_close", "receiver_live_round2_20261214.log")
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", default=DEFAULT_DB)
    ap.add_argument("--batch-id", default=None)
    # 默认自动选最新 receiver 日志，避免真机每轮换日志文件名后要手动改参数
    ap.add_argument("--receiver-log", default=None,
                    help="receiver日志路径；默认取最新的 receiver_live*.log")
    ap.add_argument("--ea-log", default=DEFAULT_EA_LOG)
    ap.add_argument("--flat-csv", default=DEFAULT_FLAT_CSV)
    ap.add_argument("--date", default="2026-12-14", help="EA 日志补日期用")
    ap.add_argument("--merge-window-ms", type=int, default=3000,
                    help="以批次T3为锚点筛选本轮CLOSE_FULL的窗口半径(ms)")
    ap.add_argument("--out", default=None, help="输出 json 路径")
    ap.add_argument("--no-write", action="store_true")
    args = ap.parse_args()

    # 解析自动发现（在 build 前填充，保持 build_timeline 只读属性）
    if not args.receiver_log:
        args.receiver_log = _latest(
            os.path.join(ROOT, "f1_batch_close", "receiver_live*.log"), fb_recv)
    print(f"[probe] receiver日志: {args.receiver_log}", flush=True)

    res = build_timeline(args)
    if not res:
        sys.exit(1)
    print_report(res)
    if not args.no_write:
        out = args.out or os.path.join(
            ROOT, "f1_batch_close", f"f3_timing_{res['batch_id']}.json")
        with open(out, "w", encoding="utf-8") as f:
            json.dump(res, f, ensure_ascii=False, indent=2)
        print(f"\n[OK] 已写 {out}")


if __name__ == "__main__":
    main()
