#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
F3 计时探针自检：用第三轮真实批次 fc-a5760e2a719146a0 回放，钉死已知基线。
纯只读，不依赖 MT5/daemon 运行；验证取数逻辑正确、分段闭合。

运行： python test_f3_timing_probe.py
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import f3_timing_probe as probe

BATCH = "fc-a5760e2a719146a0"
RECV = os.path.join(probe.ROOT, "f1_batch_close", "receiver_live_round2_20261214.log")

PASS, FAIL = [], []


def check(name, cond, detail=""):
    (PASS if cond else FAIL).append(name)
    print(f"  [{'PASS' if cond else 'FAIL'}] {name}" + (f"  {detail}" if detail else ""))


class Args:
    db = probe.DEFAULT_DB
    batch_id = BATCH
    receiver_log = RECV
    ea_log = probe.DEFAULT_EA_LOG
    flat_csv = probe.DEFAULT_FLAT_CSV
    date = "2026-12-14"
    merge_window_ms = 3000


def main():
    print("=" * 70)
    print("F3 计时探针自检（第三轮基线回放）")
    print("=" * 70)
    res = probe.build_timeline(Args())
    if not res:
        print("[FATAL] build_timeline 返回空")
        sys.exit(1)

    m = res["marks"]
    print("\n[1] 关键戳墙钟（第三轮已知基线）")
    check("T0 = 18:04:29.130", m["T0"]["wall"] == "18:04:29.130", str(m["T0"]["wall"]))
    check("T1 = 18:04:29.270", m["T1"]["wall"] == "18:04:29.270", str(m["T1"]["wall"]))
    check("T3 = 18:04:29.135", m["T3"]["wall"] == "18:04:29.135", str(m["T3"]["wall"]))
    check("T6 = 18:04:30.013", m["T6"]["wall"] == "18:04:30.013", str(m["T6"]["wall"]))
    check("T8 = 18:04:30.402", m["T8"]["wall"] == "18:04:30.402", str(m["T8"]["wall"]))
    check("T9 = 18:04:30.612", m["T9"]["wall"] == "18:04:30.612", str(m["T9"]["wall"]))

    print("\n[2] 批次/事件元数据")
    check("ticket_count = 15", res["ticket_count"] == 15, str(res["ticket_count"]))
    check("CLOSE_FULL 事件 = 15", res["close_full_events"] == 15, str(res["close_full_events"]))
    check("finalize deals = 15", res["ea_finalize_deals"] == 15, str(res["ea_finalize_deals"]))

    print("\n[3] 分段耗时（相对 T0 偏移）")
    off = {k: (m[k]["epoch_ms"] - m["T0"]["epoch_ms"]) for k in m
           if m[k]["epoch_ms"] is not None}
    check("T0→T9 = 1482ms（端到端）", off["T9"] == 1482, f"{off['T9']}ms")
    check("T8→T9 = 210ms（实际平仓）", off["T9"] - off["T8"] == 210,
          f"{off['T9'] - off['T8']}ms")
    check("T1→T6 = 743ms（静默+轮询）", off["T6"] - off["T1"] == 743,
          f"{off['T6'] - off['T1']}ms")
    check("T6→T7 = 228ms（握手授权）", off["T7"] - off["T6"] == 228,
          f"{off['T7'] - off['T6']}ms")

    print("\n[4] 分段闭合校验")
    segs = {s["seg"]: s["dur_ms"] for s in res["segments"]}
    check("加总校验 = 0", segs.get("加总校验") == 0, str(segs.get("加总校验")))

    print("\n[5] 锚定逻辑（防 T0 误抓开仓事件）")
    check("T0 落在全平窗口(非17:57开仓)", "18:04:29" in str(m["T0"]["wall"]),
          str(m["T0"]["wall"]))

    print("\n" + "=" * 70)
    print(f"结果: {len(PASS)} PASS / {len(FAIL)} FAIL")
    print("=" * 70)
    if FAIL:
        print("失败项:", FAIL)
        sys.exit(1)


if __name__ == "__main__":
    main()
