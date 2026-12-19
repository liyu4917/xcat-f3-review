# -*- coding: utf-8 -*-
"""从源文件逐字抽取 GPT 点名段落，生成纯文本证据包（无 Markdown 围栏）。"""
import io, os, datetime

BASE = r"D:\Xcat\XCAT-Cross\f1_batch_close"
OUT = os.path.join(BASE, "给GPT_v2.44_源码原文_纯文本.txt")
SEND_DIR = os.path.join(BASE, "发GPT_源码")


def read_lines(fn):
    p = os.path.join(BASE, fn)
    for enc in ("utf-8", "gbk", "cp936"):
        try:
            with io.open(p, "r", encoding=enc) as f:
                return f.read().splitlines(), enc
        except UnicodeDecodeError:
            continue
    raise RuntimeError("decode fail " + fn)


mq5, e1 = read_lines("XCAT_F3_LinkExecutor.mq5")
py, e2 = read_lines("f3_link.py")


def seg(lines, start, end):
    out = []
    for i in range(start, min(end, len(lines)) + 1):
        out.append("%4d | %s" % (i, lines[i - 1]))
    return out


L = []
L.append("=" * 72)
L.append("F3 v2.44 源码原文（逐字自源文件抽取，非转述；行号=源文件真实行号）")
L.append("生成时间: 2026-12-12")
L.append("来源: XCAT_F3_LinkExecutor.mq5 (编码 %s) / f3_link.py (编码 %s)" % (e1, e2))
L.append("格式: 每行 = [行号] | [源码原文]；本文件为纯文本，未使用任何 Markdown 代码块围栏")
L.append("=" * 100)
L.append("")

MQ5 = "XCAT_F3_LinkExecutor.mq5"
PY = "f3_link.py"

mq5_sections = [
    ("版本号", 31, 31),
    ("冻结标记常量 define（附近上下文）", 211, 218),
    ("WalPersistAll —— 落盘 5 路径实现", 454, 490),
    ("冻结标记读写 WalSetFreezeMarker / WalHasFreezeMarker", 492, 515),
    ("CALL_AUTH_REQUEST 前 WAL 预检（不发 ACK11 的 fail-closed）", 700, 760),
    ("FrozenGateReject —— 最早入口统一门禁", 840, 864),
    ("HandleCommand 入口 + EXECUTE_BATCH 的 WAL 初始化路径", 865, 972),
    ("CMD7 CALL_AUTHORIZED —— 独立 UNKNOWN/WAL 硬门禁", 973, 1046),
    ("CMD8 CALL_AUTH_REJECTED —— 先落冻结标记", 1148, 1164),
    ("CMD_EMERGENCY_NOTICE —— 先落冻结标记", 1165, 1185),
    ("CMD_REVOKE —— 分支（门禁下不可达）", 1186, 1200),
    ("OnInit —— 冻结标记优先于旧 WAL 快照恢复", 1258, 1312),
]

py_sections = [
    ("_wait_ack —— 只读 ACK、不重发命令、超时抛 LinkTimeout", 136, 168),
    ("prepare", 189, 196),
    ("send_execute_and_collect_intents —— EXECUTE_BATCH 调用方", 197, 232),
    ("commit_and_grant —— GRANT 调用方", 233, 274),
    ("submit_intents", 275, 283),
    ("await_call_auth_request", 284, 296),
    ("authorize_on_request", 297, 370),
    ("_assert_worker_active / _freeze_worker", 371, 384),
    ("_raise_call_auth_rejected", 385, 398),
    ("authorize_and_get_result —— CALL_AUTHORIZED 调用方", 399, 433),
    ("two_step_authorize —— 外层编排", 434, 441),
    ("recover_no_resend", 442, 450),
    ("reconcile", 451, 473),
    ("emergency —— 唯一把 ACK_FENCE_REJECT 当终态", 474, 480),
    ("revoke", 481, 495),
]

for fname, lines, sections, enc in [
    (MQ5, mq5, mq5_sections, e1),
    (PY, py, py_sections, e2),
]:
    L.append("")
    L.append("#" * 100)
    L.append("# 源文件: %s （共 %d 行）" % (fname, len(lines)))
    L.append("#" * 100)
    for title, s, e in sections:
        L.append("")
        L.append("---- [%s]  %s  L%d-L%d ----" % (fname, title, s, e))
        L.append("-" * 72)
        L.extend(seg(lines, s, e))

with io.open(OUT, "w", encoding="utf-8", newline="\n") as f:
    f.write("\n".join(L) + "\n")

# 复制完整源文件到待发送目录
if not os.path.exists(SEND_DIR):
    os.makedirs(SEND_DIR)
import shutil
for fn in ("XCAT_F3_LinkExecutor.mq5", "f3_link.py", "f3_link_ea_sim.py", "f3_link_ea_check.py"):
    shutil.copy2(os.path.join(BASE, fn), os.path.join(SEND_DIR, fn))

print("OUT:", OUT)
print("OUT lines:", len(L))
print("SEND_DIR:", SEND_DIR)
print("copied:", ", ".join(os.listdir(SEND_DIR)))
print("mq5 version line:", mq5[30])
print("marker fn line 497:", mq5[496])
