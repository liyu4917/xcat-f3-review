# -*- coding: utf-8 -*-
"""生成给 GPT 直接修改用的 F3 v2.44 源码包（逐字复制，不转述、不改写）。"""
import os
import io
import glob
import hashlib
import shutil
import datetime

BASE = r"D:\Xcat\XCAT-Cross\f1_batch_close"
OUT = os.path.join(BASE, "源码交付_GPT可改_20261212")
SRC = os.path.join(OUT, "源码")
DOC = os.path.join(OUT, "文档")
EVI = os.path.join(OUT, "证据")

for d in (OUT, SRC, DOC, EVI):
    os.makedirs(d, exist_ok=True)

SOURCE_NAMES = [
    # 核心协议 / 运行时
    "f1_db.py",
    "f1_handoff.py",
    "f2_shm_channel.py",
    "xc_batch_shm.py",
    "f3_link.py",
    "f3_link_ea_sim.py",
    "f3_link_ea_check.py",
    "f3_link_mt5.py",
    "f3_link_crossproc.py",
    "f4_reconcile.py",
    "f5_perf_run.py",
    "f3_checksum_crosscheck.py",
    "layout_probe.py",
    "layout_compare.py",
    "XCAT_BatchExecutor.mq5",
    "XCAT_F3_LinkExecutor.mq5",
    "XCAT_F5_Executor.mq5",
    "XCAT_BatchLayoutProbe.mq5",
    # 测试
    "test_f1_handoff.py",
    "test_f2_shm.py",
    "test_f3_link.py",
    "test_f3_acceptance.py",
    "test_f3_frozen_gate.py",
    "test_f3_freeze_marker.py",
    "test_f3_disk_unwritable.py",
    "test_f3_gpt3.py",
    "test_f3_gpt4.py",
    "test_f3_gpt5.py",
]

EVIDENCE_SPECS = [
    (os.path.join(BASE, "发GPT_源码", "测试原始输出.txt"), "磁盘边界_测试原始输出.txt"),
    (os.path.join(BASE, "发GPT_源码", "磁盘完全不可写边界_测试结果_直接转发.txt"), "磁盘完全不可写边界_测试结果_直接转发.txt"),
    (os.path.join(BASE, "发GPT_源码", "SHA256清单.txt"), "旧版_SHA256清单_仅供核对.txt"),
    (os.path.join(BASE, "发GPT_源码", "commit_cfee8a3_完整diff.txt"), "commit_cfee8a3_完整diff.txt"),
    (os.path.join(BASE, "给GPT_v2.44_源码原文_纯文本.txt"), "给GPT_v2.44_源码原文_纯文本.txt"),
    (os.path.join(BASE, "_gen_source_packet.py"), "_gen_source_packet.py"),
    (os.path.join(BASE, "_probe_disk_full_unwritable.py"), "_probe_disk_full_unwritable.py"),
    (os.path.join(BASE, "_probe_db_fence_backstop.py"), "_probe_db_fence_backstop.py"),
    (os.path.join(BASE, "_probe_cmd8_persist.py"), "_probe_cmd8_persist.py"),
    (os.path.join(BASE, "f3_link_mt5_results.json"), "f3_link_mt5_results.json"),
    (os.path.join(BASE, "f3_link_crossproc_results.json"), "f3_link_crossproc_results.json"),
    (os.path.join(BASE, "f5_perf_results.json"), "f5_perf_results.json"),
    (os.path.join(BASE, "layout_python.json"), "layout_python.json"),
    (os.path.join(BASE, "xcat_f3_checksum_mql5.csv"), "xcat_f3_checksum_mql5.csv"),
    (os.path.join(BASE, "xcat_layout_mql5.csv"), "xcat_layout_mql5.csv"),
]


def sha256(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def read_text(path):
    raw = open(path, "rb").read()
    for enc in ("utf-8-sig", "utf-8", "gbk", "cp936"):
        try:
            return raw.decode(enc), enc
        except UnicodeDecodeError:
            continue
    return raw.decode("utf-8", errors="replace"), "utf-8/replace"


# 1) 逐字复制权威源码
missing = []
for name in SOURCE_NAMES:
    p = os.path.join(BASE, name)
    if not os.path.isfile(p):
        missing.append(name)
        continue
    shutil.copy2(p, os.path.join(SRC, name))
if missing:
    raise SystemExit("缺失源码文件: " + ", ".join(missing))

# 2) 复制文档（根目录全部 md + 导航）
doc_paths = sorted(glob.glob(os.path.join(BASE, "*.md")))
nav = os.path.join(BASE, "GPT复核交付_F3方案C", "00_先看_源码导航.md")
if os.path.isfile(nav):
    doc_paths.append(nav)
seen = set()
for p in doc_paths:
    name = os.path.basename(p)
    if name in seen:
        continue
    seen.add(name)
    shutil.copy2(p, os.path.join(DOC, name))

# 3) 复制证据（不改内容）
for src, dst in EVIDENCE_SPECS:
    if os.path.isfile(src):
        shutil.copy2(src, os.path.join(EVI, dst))

# 4) 生成“给 GPT 直接转发”的任务说明（纯文本，无 Markdown 围栏）
task_txt = """F3 v2.44 源码交付 —— 请 GPT 直接修改
生成时间：{now}
来源：D:\\Xcat\\XCAT-Cross\\f1_batch_close
代码提交：cfee8a3842c82b8ac77790135f8616547c89d69b（本地，未推送）
文档提交：e2713b381692ed2faa24d5d0313dd2d5c93b0c43（本地，未推送）

================================================================================
一、你现在拿到的东西
================================================================================
1) 源码/ 目录：唯一权威源码，均从 f1_batch_close 根目录逐字复制，未改写。
2) 文档/ 目录：F0-F5 报告、第七/八/九轮整改报告、协议增补、给 GPT 的历次直接转发文本。
3) 证据/ 目录：磁盘不可写边界的测试原始输出、直接转发结论、探测脚本、commit diff、旧版 SHA 清单。
4) 全部源码原文_纯文本.txt：把所有源码逐字拼接成一个纯文本文件（无 Markdown 代码块围栏），方便直接贴给模型。
5) SHA256清单.txt：本包所有文件的哈希，可核对是否被篡改。

注意：源码/ 是你要改的；证据/ 和 文档/ 只读，不要当作待改源码。

================================================================================
二、当前状态（不要重新做已完成的事）
================================================================================
- F0-F5 已完成；方案 C（ACK11 → worker BEGIN IMMEDIATE 裁决 → CMD7 → EA OrderSendAsync）已落地。
- v2.44 已编译（0 error / 0 warning，ex5 53150B）并放到终端 Experts 目录，但尚未重载真机。
- 场景 A 通过；场景 B 曾暴露 FROZEN 下新批次覆盖损坏 WAL 的 P1，已用 v2.42 最早入口门禁修复；v2.44 又修了 CMD8/EMERGENCY 的 WAL 落盘失败重启缺口（独立 freeze marker）。
- 场景 C~I 未执行；无 live；未推送 GitHub。
- 全链路无重投：_wait_ack() 只读 ACK，超时 LinkTimeout fail-closed；EXECUTE_BATCH/GRANT/CALL_AUTHORIZED 的等待集合均不含 ACK_FENCE_REJECT。
- 已签/未签：请按你自己的判断，本包不再替 GPT 预设立场。

================================================================================
三、本次请你改的唯一缺口（磁盘完全不可写边界）
================================================================================
场景：CMD8（CALL_AUTH_REJECTED）或 EMERGENCY 到达时，freeze marker 和 WAL 都写不进磁盘。
EA 内存可置 FROZEN，但无法持久化；重启后磁盘上旧 WAL 仍是干净 GRANTED、无 marker。

实测结论（证据在 证据/磁盘完全不可写边界_测试结果_直接转发.txt）：
1) EMERGENCY：worker 调 bump_emergency_fence() 持久化 EMERGENCY_ACTIVE；重授权 FenceRejected；旧 CMD7 不下单。兜底成立。
2) CMD8：不 bump fence，call_attempted 回滚为 0，worker_frozen=False，无持久拒绝记录。
   - 若 EA 复活后仍带原错误字段：连续 AckMismatch，不会重授权。
   - 若 EA 复活后字段自愈为合法值：two_step_authorize 可再次 0→1 授权成功，具备下发 CMD7 条件。
这是当前待裁决/待修缺口。

请你决定并处理：
  A) 接受限定兜底（错误字段持续被拒 + 旧 CMD7 有 UNKNOWN 硬门禁），关闭该项；或
  B) 做最小修复：CMD8 拒绝时也在 worker DB 持久化该批次/意图的拒绝状态（或批次级 reject fence），使合法字段重投同样被拒。
若选 B，请严格保持最小改动，并说明会影响哪些文件、给出可直接替换的 diff。

================================================================================
四、硬约束（改代码时不要越过）
================================================================================
- 不动快车道 v1（EA→共享内存→relay→bridge→copy_engine 一行不改）。
- 不改 F0-F2 冻结文档的字段定义与取值；不改 WAL 行格式/checksum/state 枚举。
- ack_type=11、command_type=7/8 协议不变；单写者约束不变（ACK 区仅 EA 写，CMD 区仅 worker 写）。
- 任何 FROZEN / WAL 损坏 / UNKNOWN 未对账状态，不得重授权、不得重发命令、不得下单、不得覆盖故障现场。
- Worker 全链路 0 重投；被门禁拒绝的命令不得重新投递。
- 只做 dry-run 验证，不 live；改完请给测试结果和 diff，不要自己推送。

================================================================================
五、优先看这些文件
================================================================================
1) 源码/XCAT_F3_LinkExecutor.mq5  —— EA 侧门禁 / WAL / freeze marker（v2.44，1397 行）
2) 源码/f3_link.py               —— worker 授权与 CMD8/EMERGENCY（含 _wait_ack）
3) 源码/f1_db.py                 —— mark_intents_call_attempted_batch / bump_emergency_fence 等事务
4) 源码/f3_link_ea_sim.py        —— SimEA 同构实现，真实测试用
5) 源码/f3_link_ea_check.py      —— 静态一致性检查（含 O 组）
6) 源码/test_f3_disk_unwritable.py —— 本次边界测试
7) 文档/F3_协议增补_CallAuthRequest.md
8) 文档/F3_第九轮整改报告.md
9) 证据/磁盘完全不可写边界_测试结果_直接转发.txt

================================================================================
六、交付要求
================================================================================
请输出：
- 你选 A 还是 B，理由；
- 若选 B：逐文件 diff（或完整替换文件）+ 新增/修改的测试；
- 受影响的状态机/DB 字段说明；
- 如何回归：哪些 pytest 用例、期望 PASS 数、是否需要真机 dry-run；
- 明确声明不改 fast lane v1 / 不 live / 不推送。
""".format(now=datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S"))

with io.open(os.path.join(OUT, "给GPT_修改任务_直接转发.txt"), "w", encoding="utf-8", newline="\n") as f:
    f.write(task_txt)

# 5) 生成“全部源码原文_纯文本.txt”，无 Markdown 围栏
combined_path = os.path.join(OUT, "全部源码原文_纯文本.txt")
parts = []
parts.append("=" * 88)
parts.append("F3 v2.44 全部源码原文（逐字抽取，无 Markdown 代码块围栏）")
parts.append("生成时间: " + datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S"))
parts.append("说明: 每个文件以 [BEGIN FILE] / [END FILE] 分隔；源码/ 目录下为可直接修改的原始文件。")
parts.append("=" * 88)
for i, name in enumerate(SOURCE_NAMES, 1):
    p = os.path.join(SRC, name)
    text, enc = read_text(p)
    parts.append("")
    parts.append("=" * 88)
    parts.append("[BEGIN FILE %02d/%02d] %s | sha256=%s | encoding=%s" % (i, len(SOURCE_NAMES), name, sha256(p), enc))
    parts.append("=" * 88)
    parts.extend(text.splitlines())
    parts.append("=" * 88)
    parts.append("[END FILE %02d/%02d] %s" % (i, len(SOURCE_NAMES), name))
    parts.append("=" * 88)
with io.open(combined_path, "w", encoding="utf-8", newline="\n") as f:
    f.write("\n".join(parts) + "\n")

# 6) SHA256 清单（不含清单自身）
manifest_path = os.path.join(OUT, "SHA256清单.txt")
rows = []
for root, dirs, files in os.walk(OUT):
    dirs.sort()
    for fn in sorted(files):
        p = os.path.join(root, fn)
        if os.path.abspath(p) == os.path.abspath(manifest_path):
            continue
        rel = os.path.relpath(p, OUT).replace("\\", "/")
        rows.append("%s  %10d  %s" % (sha256(p), os.path.getsize(p), rel))
with io.open(manifest_path, "w", encoding="utf-8", newline="\n") as f:
    f.write("F3 v2.44 GPT 可改源码包 SHA-256 清单\n")
    f.write("生成时间: " + datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S") + "\n")
    f.write("格式: SHA256  字节数  相对路径\n")
    f.write("=" * 100 + "\n")
    f.write("\n".join(rows) + "\n")

# 7) 打包 ZIP
zip_path = OUT + ".zip"
if os.path.exists(zip_path):
    os.remove(zip_path)
shutil.make_archive(OUT, "zip", root_dir=BASE, base_dir=os.path.basename(OUT))

print("OUT_DIR:", OUT)
print("SOURCE_FILES:", len(SOURCE_NAMES))
print("DOC_FILES:", len(seen))
print("EVIDENCE_FILES:", len([1 for s, _ in EVIDENCE_SPECS if os.path.isfile(s)]))
print("COMBINED_LINES:", sum(1 for _ in io.open(combined_path, "r", encoding="utf-8")))
print("ZIP:", zip_path)
print("ZIP_SHA256:", sha256(zip_path))
print("ZIP_BYTES:", os.path.getsize(zip_path))
