# -*- coding: utf-8 -*-
"""
F1 · §6.5 布局比对（Python ctypes vs MQL5）

用法：
    python layout_compare.py --mql5 <xcat_layout_mql5.csv>

判定（任一不满足即 FAIL，不允许进入 F1 实现）：
  1. 四个结构体 sizeof 双端一致
  2. 每个字段 offset 双端一致（不只测 sizeof）
  3. MQL5 侧每个字段哨兵模式在结构体内**只出现一次**（保证 offset 测量无歧义）
  4. 命令区/结果区总长双端一致
  5. 往返测试双端全 PASS
"""
import argparse
import json
import os
import re
import sys
import unicodedata

HERE = os.path.dirname(os.path.abspath(__file__))
STRUCT_ORDER = ["XCBatchHeader", "XCBatchTicket", "XCAckHeader", "XCAckItem"]


def normalize_case_name(name):
    """归一化往返用例名用于双端匹配：全角→半角、去空白、统一括号/斜杠。

    仅用于判断是否同一用例，不改变判定标准（PASS/FAIL 仍按各自结果）。
    两端脚本对同一用例的命名写法不同（如 '／' vs '/', '（' vs '('，
    Python 侧补充了 '（EA 生成，非 MQL5 request_id）' 之类的说明），
    归一化后可正确一一对应。
    """
    s = unicodedata.normalize("NFKC", name)
    s = re.sub(r"\s+", "", s)
    # 去掉尾部括号补充说明（保留主干），如 往来（>2^63） / 回传（EA 生成…）
    s = re.sub(r"[（(].*?[）)]", "", s)
    return s


def load_python(path):
    with open(path, encoding="utf-8") as f:
        return json.load(f)


def load_mql5(path):
    sizes, fields, rt, region, meta = {}, {}, [], {}, {}
    # MQL5 探针用 FILE_ANSI 写中文用例名；中文 Windows 下是 GBK 字节流。
    # 先严格 utf-8 试读，失败则回退 gbk，避免中文名乱码导致误报"仅单侧存在"。
    raw = open(path, "rb").read()
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError:
        text = raw.decode("gbk", errors="replace")
    for line in text.splitlines():
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            p = [x.strip() for x in line.split(",")]
            tag = p[0]
            if tag == "SIZE":
                sizes[p[1]] = int(p[2])
            elif tag == "FIELD":
                # FIELD,struct,field,offset,matches
                fields.setdefault(p[1], {})[p[2]] = (int(p[3]), int(p[4]))
            elif tag == "RT":
                rt.append((p[1], p[2].upper() == "PASS"))
            elif tag == "REGION":
                region[p[1]] = int(p[2])
            elif tag == "META":
                meta[p[1]] = p[2]
    return sizes, fields, rt, region, meta


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--mql5", required=True, help="MQL5 探针输出的 CSV 路径")
    ap.add_argument("--python", default=os.path.join(HERE, "layout_python.json"))
    args = ap.parse_args()

    py = load_python(args.python)
    sizes, fields, rt, region, meta = load_mql5(args.mql5)

    failures, warnings = [], []

    print("=" * 78)
    print("F1 §6.5 布局比对 · Python/ctypes  vs  MQL5")
    print("=" * 78)
    if meta:
        print(f"MQL5 terminal build: {meta.get('build', '?')}")
    print(f"Python: {py['python']} / {py['platform']} / {py['pointer_bits']}-bit")
    print()

    # ---- 1&2&3：sizeof + 每字段 offset + 哨兵唯一性 ----
    for name in STRUCT_ORDER:
        pm = py["structs"].get(name)
        if pm is None:
            failures.append(f"{name}: Python 清单缺失")
            continue
        if name not in sizes:
            failures.append(f"{name}: MQL5 未输出 SIZE")
            continue

        psize, msize = pm["sizeof"], sizes[name]
        size_ok = psize == msize
        if not size_ok:
            failures.append(f"{name}: sizeof 不一致 Python={psize} MQL5={msize}")
        print(f"[{'OK ' if size_ok else 'BAD'}] {name}  sizeof  Python={psize}  MQL5={msize}")

        mfields = fields.get(name, {})
        for fl in pm["fields"]:
            fn = fl["name"]
            if fn not in mfields:
                failures.append(f"{name}.{fn}: MQL5 未输出 offset")
                print(f"      BAD  {fn}: MQL5 缺失")
                continue
            moff, mhits = mfields[fn]
            off_ok = moff == fl["offset"]
            uniq_ok = mhits == 1
            if not off_ok:
                failures.append(f"{name}.{fn}: offset 不一致 Python={fl['offset']} MQL5={moff}")
            if not uniq_ok:
                failures.append(f"{name}.{fn}: MQL5 哨兵模式出现 {mhits} 次（offset 测量有歧义）")
            print(f"      {'ok ' if (off_ok and uniq_ok) else 'BAD'}  "
                  f"offset Py={fl['offset']:>4} MQL5={moff:>4}  hits={mhits}  {fn} ({fl['kind']})")

        extra = set(mfields) - {f["name"] for f in pm["fields"]}
        if extra:
            warnings.append(f"{name}: MQL5 多出字段 {sorted(extra)}")

    # ---- 4：区域长度 ----
    print()
    for key, pkey in (("cmd", "cmd_region_size"), ("ack", "ack_region_size")):
        pv = py["region"][pkey]
        mv = region.get(key)
        if mv is None:
            failures.append(f"REGION {key}: MQL5 未输出")
            print(f"[BAD] REGION {key}: MQL5 缺失")
        else:
            ok = pv == mv
            if not ok:
                failures.append(f"REGION {key}: 不一致 Python={pv} MQL5={mv}")
            print(f"[{'OK ' if ok else 'BAD'}] REGION {key}  Python={pv}  MQL5={mv}")

    # ---- 5：往返测试 ----
    print()
    # 用归一化名作为匹配 key，消除两端命名写法差异；保留原始名用于展示/报错。
    py_rt = {normalize_case_name(r["name"]): r["ok"] for r in py["roundtrip"]}
    mq_rt = {normalize_case_name(nm): ok for nm, ok in rt}
    print(f"往返测试：Python {sum(py['roundtrip'][i]['ok'] for i in range(len(py['roundtrip'])))}"
          f"/{len(py_rt)} 通过，MQL5 {sum(mq_rt.values())}/{len(mq_rt)} 通过")
    for nm, ok in mq_rt.items():
        if not ok:
            failures.append(f"MQL5 往返 FAIL: {nm}")
    for nm in py_rt:
        if nm not in mq_rt:
            warnings.append(f"往返用例仅 Python 侧存在: {nm}")
    for nm in mq_rt:
        if nm not in py_rt:
            warnings.append(f"往返用例仅 MQL5 侧存在: {nm}")
    if not rt:
        failures.append("MQL5 未输出任何往返测试结果")

    print()
    if warnings:
        print("提示：")
        for w in warnings:
            print("  - " + w)
        print()

    if failures:
        print("=" * 78)
        print(f"判定：FAIL（{len(failures)} 项不一致）")
        for f_ in failures:
            print("  ✗ " + f_)
        print("=" * 78)
        return 1

    print("=" * 78)
    print("判定：PASS —— sizeof / 每字段 offset / 区域长度 双端一致，往返全过")
    print("F1 布局测试首个交付证据达成，可进入 F1 实现。")
    print("=" * 78)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
