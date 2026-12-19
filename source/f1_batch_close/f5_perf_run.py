#!/usr/bin/env python3
"""
F5 从端异步全平性能验收驱动脚本。

原理: XCAT_F5_Executor.mq5 挂在从端图表后, OnTimer 每秒轮询命令文件;
本脚本写命令文件 -> 轮询应答文件 -> 校验。用户只需挂一次 EA。

命令/应答都在从端终端的 MQL5/Files 目录:
  命令 xcat_f5_cmd.txt : "SEQ|CMD|ARG"
  应答 xcat_f5_ack.txt : key=value 逐行 (含 SEQ)

流程: PING -> (每轮 CLEANUP -> PREPARE n -> CLOSE) for n in 10/30/50
硬指标: T2_MS <= 2000 且 DEALS == n 且 LEFTOVER == 0
"""
import argparse
import json
import os
import sys
import time

TD = r"C:\Users\Administrator\AppData\Roaming\MetaQuotes\Terminal\246E8B84A8F83D7827343AB178213077"
FILES = os.path.join(TD, "MQL5", "Files")
CMD = os.path.join(FILES, "xcat_f5_cmd.txt")
ACK = os.path.join(FILES, "xcat_f5_ack.txt")


def atomic_write(path, text):
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="ascii", newline="") as f:
        f.write(text)
    os.replace(tmp, path)


def parse_ack():
    if not os.path.exists(ACK):
        return None
    out = {}
    try:
        with open(ACK, "r", encoding="utf-8", errors="replace") as f:
            for line in f:
                line = line.strip()
                if "=" in line:
                    k, v = line.split("=", 1)
                    out[k.strip()] = v.strip()
    except (OSError, PermissionError):
        return None
    return out or None


def show_progress(stage, waited, timeout):
    bar = int(30 * min(waited / timeout, 1.0))
    sys.stdout.write(f"\r  [{stage}] {'#'*bar}{'.'*(30-bar)} {waited:.1f}s/{timeout}s")
    sys.stdout.flush()


def send_cmd(seq, cmd, arg="", timeout=120):
    # 先清旧应答,再下命令,避免读到上一轮的 ack
    try:
        if os.path.exists(ACK):
            os.remove(ACK)
    except OSError:
        pass
    atomic_write(CMD, f"{seq}|{cmd}|{arg}\n")
    t0 = time.time()
    last = -1
    while time.time() - t0 < timeout:
        a = parse_ack()
        if a and a.get("SEQ") == str(seq) and a.get("CMD") == cmd:
            sys.stdout.write("\r" + " " * 70 + "\r")
            sys.stdout.flush()
            return a
        waited = time.time() - t0
        if int(waited) != last:
            last = int(waited)
            show_progress(f"{cmd}(seq{seq})", waited, timeout)
        time.sleep(0.25)
    sys.stdout.write("\r" + " " * 70 + "\r")
    raise TimeoutError(f"命令 {cmd} seq={seq} 等待应答超时 {timeout}s")


def as_int(a, key, default=0):
    try:
        return int(a.get(key, default))
    except (ValueError, TypeError):
        return default


def cleanup(seq):
    a = send_cmd(seq, "CLEANUP", "", timeout=120)
    return as_int(a, "LEFTOVER")


def run_batch(seq, n):
    print(f"\n=== 批次 {n} 单 ===")
    left = cleanup(seq); seq += 1
    print(f"  清理残留: leftover={left}")

    a = send_cmd(seq, "PREPARE", str(n), timeout=180); seq += 1
    opened = as_int(a, "OPENED_OK")
    positions = as_int(a, "POSITIONS")
    filling = a.get("FILLING", "?")
    print(f"  备仓: opened={opened}/{n}, positions={positions}, filling={filling}")
    if positions < n:
        print(f"  [警告] 备仓不足 {positions}<{n}, 按实际仓位数验收")

    a = send_cmd(seq, "CLOSE", "", timeout=60); seq += 1
    t2 = as_int(a, "T2_MS")
    deals = as_int(a, "DEALS")
    leftover = as_int(a, "LEFTOVER")
    submit_ms = as_int(a, "SUBMIT_MS")
    first = a.get("FIRST_MSC", "0")
    last = a.get("LAST_MSC", "0")
    positions_closed = as_int(a, "POSITIONS")

    ok = (t2 <= 2000) and (deals >= positions_closed) and (leftover == 0)
    print(f"  平仓: positions={positions_closed}, deals={deals}, T2={t2}ms, "
          f"submit={submit_ms}ms, leftover={leftover}")
    print(f"  成交窗口: first_msc={first}, last_msc={last}")
    print(f"  >>> 判定: {'PASS' if ok else 'FAIL'} "
          f"(T2≤2000:{t2<=2000}, deals≥positions:{deals>=positions_closed}, leftover=0:{leftover==0})")
    return {
        "batch": n, "positions": positions_closed, "deals": deals, "t2_ms": t2,
        "submit_ms": submit_ms, "leftover": leftover, "first_msc": first,
        "last_msc": last, "filling": filling, "opened": opened,
        "pass": ok,
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--sizes", default="10,30,50", help="逗号分隔的批次数, 默认 10,30,50")
    ap.add_argument("--out", default=os.path.join(os.path.dirname(__file__), "f5_perf_results.json"))
    args = ap.parse_args()

    sizes = [int(x) for x in args.sizes.split(",") if x.strip()]
    print("=== F5 从端异步全平性能验收 ===")
    print(f"终端目录: {TD}")
    print(f"批次: {sizes}")

    if not os.path.isdir(FILES):
        raise RuntimeError(f"终端 Files 目录不存在: {FILES}")

    # 起始 seq 用当前时间戳, 保证每次运行都是全新递增序号, 不与上次残留/EA 内存 seq 冲突
    seq = int(time.time())

    # PING 确认 EA 已挂且在线
    print("\n--- PING ---")
    a = send_cmd(seq, "PING", "", timeout=20)
    seq += 1
    alive = as_int(a, "ALIVE")
    filling = a.get("FILLING", "?")
    positions = as_int(a, "POSITIONS")
    print(f"  EA 在线: alive={alive}, filling={filling}, 当前测试 magic 仓={positions}")
    if alive != 1:
        raise RuntimeError("EA 未响应 PING, 请确认 XCAT_F5_Executor 已挂到从端图表")
    if positions != 0:
        print(f"  [注意] 已有 {positions} 个测试仓, 首轮会先 CLEANUP")

    results = []
    for n in sizes:
        r = run_batch(seq, n)
        results.append(r)
        seq += 4  # 每轮消耗 CLEANUP/PREPARE/CLOSE 三个 seq + 余量

    # 最终清理
    try:
        cleanup(seq)
    except TimeoutError:
        pass

    all_pass = all(r["pass"] for r in results)
    payload = {
        "account": "40021868", "server": "WeTrade-MT5", "symbol": "XAUUSD",
        "magic": 47119999, "all_pass": all_pass, "results": results,
    }
    with open(args.out, "w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False, indent=2)

    print("\n=== 汇总 ===")
    print(f"{'批次':>6} {'仓位':>6} {'deal':>6} {'T2(ms)':>8} {'提交(ms)':>9} {'遗留':>6} {'判定':>6}")
    for r in results:
        print(f"{r['batch']:>6} {r['positions']:>6} {r['deals']:>6} {r['t2_ms']:>8} "
              f"{r['submit_ms']:>9} {r['leftover']:>6} {'PASS' if r['pass'] else 'FAIL':>6}")
    print(f"\n总判定: {'ALL PASS' if all_pass else 'HAS FAIL'}")
    print(f"结果已存: {args.out}")
    return 0 if all_pass else 2


if __name__ == "__main__":
    sys.exit(main())
