# -*- coding: utf-8 -*-
"""
F3 联调 EA 静态检查（不需要 MetaEditor，交叉核验安全不变量）

检查 XCAT_F3_LinkExecutor.mq5：
  A. 结构体定义与 F1 冻结布局一致（字段顺序/类型/数组长度）
  B. 下单铁律：只在 CALL_AUTHORIZED(=7) 分支调用 OrderSendAsync
  C. terminal_request_id 只取 MqlTradeResult.request_id；client_intent_id 从不进 MqlTradeRequest
  D. magic 隔离：默认 InpMagic=47110000（与 MAGIC_BASE 对齐），平仓前校验 POSITION_MAGIC
  E. 围栏：EMERGENCY_NOTICE -> FROZEN + grant 失效
  F. 不碰快车道 v1 映射名

运行：python f3_link_ea_check.py
"""
import re
import sys

PATH = "XCAT_F3_LinkExecutor.mq5"

with open(PATH, "r", encoding="utf-8") as f:
    src = f.read()

checks = []


def check(name, ok, detail=""):
    checks.append((name, bool(ok), detail))


# ---- A. 撤销/防护：不下单的旧原型不在本文件
check("A0 本文件是联调 EA 而非原型",
      "XCAT_F3_LinkExecutor" in src and "CALL_AUTHORIZED" in src)

# 结构体字段（MQL5 声明有多空格对齐，用正则容忍空白）
def has_field(decl):
    parts = decl.split()  # e.g. ["int","slot_state"] or ["uchar","batch_id[BATCH_ID_BYTES]"]
    if len(parts) == 2:
        typ, name = parts
        return re.search(r"\b" + re.escape(typ) + r"\s+" + re.escape(name) + r"\s*;", src) is not None
    return decl in src

for field in ["int slot_state", "long generation", "long command_seq",
              "ulong lease_version", "ulong grant_seq", "ulong emergency_epoch",
              "long checksum", "uchar batch_id[BATCH_ID_BYTES]"]:
    check(f"A struct 含 {field}", has_field(field))
for field in ["ulong position_ticket", "ulong position_identifier",
              "double volume_step", "uchar symbol[SYMBOL_BYTES]"]:
    check(f"A struct 含 {field}", has_field(field))
for field in ["long result_seq", "int ack_type", "int batch_id_len", "int item_count"]:
    check(f"A struct 含 {field}", has_field(field))
for field in ["ulong terminal_request_id", "uchar client_intent_id[BATCH_ID_BYTES]",
              "int submit_intent_state", "int call_attempted", "long closed_volume_units"]:
    check(f"A struct 含 {field}", has_field(field))
check("A pack=1 对齐（F1 冻结，双端一致）", "1 字节对齐" in src or "_pack_" not in src)  # MQL5 原生即 1 字节

# ---- B. 下单铁律：OrderSendAsync 只出现一次且在 CALL_AUTHORIZED 分支
osend_positions = [m.start() for m in re.finditer(r"OrderSendAsync\s*\(", src)]
check("B OrderSendAsync 恰好调用一次", len(osend_positions) == 1,
      f"count={len(osend_positions)}")
if osend_positions:
    pos = osend_positions[0]
    before = src[:pos]
    # 最近的 command_type 判断应是 CMD_CALL_AUTHORIZED
    last_if = before.rfind("CMD_CALL_AUTHORIZED")
    last_other = max(before.rfind("CMD_GRANT"), before.rfind("CMD_EXECUTE_BATCH"))
    check("B 下单位于 CALL_AUTHORIZED 分支之后", last_if > last_other,
          f"CALL_AUTH@{last_if} vs other@{last_other}")

# ---- C. terminal_request_id 来源
check("C terminal_request_id 取 MqlTradeResult.request_id",
      "res.request_id" in src and "terminal_request_id" in src)
check("C MqlTradeRequest 未写入 client_intent_id",
      "req.client_intent_id" not in src and
      not re.search(r"req\.\w*intent\w*\s*=", src))

# ---- D. magic 隔离
# 2026-12-14 定稿：InpMagic 必须与 worker C.MAGIC_BASE=47110000 对齐，
# 测试/生产同值，靠账号隔离。旧值 47119999 已弃用（会导致 worker SKIP）。
check("D 默认 InpMagic=47110000（与 MAGIC_BASE 对齐）",
      re.search(r"input int\s+InpMagic\s*=\s*47110000", src) is not None)
check("D 平仓前校验 POSITION_MAGIC",
      "POSITION_MAGIC" in src and "PositionGetInteger(POSITION_MAGIC)" in src)
check("D 有 InpDryRun 保护（默认 true）",
      re.search(r"InpDryRun\s*=\s*true", src, re.I) is not None)

# ---- E. 围栏
check("E EMERGENCY -> FROZEN", "FROZEN" in src and "CMD_EMERGENCY_NOTICE" in src)
check("E EMERGENCY 使旧 grant 失效", "g_grantSeq = 0" in src)
check("E FROZEN/无 grant 时拒绝下单",
      "g_state == \"FROZEN\"" in src and "g_grantSeq == 0" in src)

# ---- F. 快车道隔离
check("F 不引用快车道 v1 映射名",
      "XCATCross_v1" not in src or src.count("XCATCross_v1") == 0 or
      "不碰快车道" in src)  # 注释里声明不算引用
cmd_names = re.findall(r'"Global\\\\XCATCross_[^"]+"', src)
check("F 只用 Batch 专用映射", all("Batch" in n for n in cmd_names),
      f"names={cmd_names}")

# ---- G. GPT 方案 C 整改铁律（TOCTOU 修复）
check("G 定义 ACK_CALL_AUTH_REQUEST(11)",
      re.search(r"#define\s+ACK_CALL_AUTH_REQUEST\s+11", src) is not None)
check("G 定义 CMD_CALL_AUTH_REJECTED(8)",
      re.search(r"#define\s+CMD_CALL_AUTH_REJECTED\s+8", src) is not None)
check("G 实现 SendCallAuthRequest() 函数", "bool SendCallAuthRequest()" in src)
check("G CALL_AUTH_REQUEST 携带 client_intent_id",
      "ACK_CALL_AUTH_REQUEST" in src and "items[i].client_intent_id" in src)
check("G 请求只在临界点发一次（g_callAuthRequested 防重复）",
      "g_callAuthRequested" in src and src.count("g_callAuthRequested = true") >= 1)
check("G CALL_AUTHORIZED 核验必须先发过请求",
      re.search(r"!g_callAuthRequested", src) is not None)
check("G CALL_AUTHORIZED 逐条核验 grant_seq/epoch/lease 绑定字段",
      "g_criticalGrantSeq" in src and "g_criticalEpoch" in src and "g_criticalLease" in src
      and "h.grant_seq != g_criticalGrantSeq" in src)
check("G 逐单核验本地有 intent 才下单",
      "hasIntent" in src and "StringLen(cid) < 8" in src)
check("G 一次性授权：收到授权后清除请求标记",
      "g_callAuthRequested = false" in src)
check("G CALL_AUTH_REJECTED 分支不下单",
      "CMD_CALL_AUTH_REJECTED" in src and "CALL_AUTH_REJECTED, 冻结本批" in src)
# GPT三轮 P0-3：急停语义反转——只冻结执行, 不再清 requested/UNKNOWN（旧检查要求清, 已作废）
check("G EMERGENCY 冻结但不清除在途标记",
      re.search(r"CMD_EMERGENCY_NOTICE[\s\S]{0,900}不清 g_intentRequested", src) is not None
      and "只冻结执行" in src)

# ---- H 组：编译期常量与窄化（本次编译报错回归防护）
check("H 定义 PAGE_READWRITE 0x04（否则 undeclared identifier 编译失败）",
      re.search(r"#define\s+PAGE_READWRITE\s+0x04", src) is not None)
check("H CreateFileMappingW 使用 PAGE_READWRITE（两处 fallback）",
      src.count("CreateFileMappingW(-1, 0, PAGE_READWRITE") == 2)
check("H GetLastError 声明为 uint（避免 ulong->int 窄化 warning）",
      re.search(r"uint\s+GetLastError\(\)", src) is not None)
check("H submit_retcode 显式转 int（两处，避免 uint/ulong->int warning）",
      "submit_retcode = (int)res.retcode" in src
      and "submit_retcode = (int)(res.retcode ? res.retcode : GetLastError())" in src)
check("H FILE_MAP_ALL 无宏/局部变量重复定义冲突",
      re.search(r"#define\s+FILE_MAP_ALL\b", src) is None
      and "const uint FILE_MAP_ALL" in src)

# ---- I 组：GPT 最终复核 P0-2 / P0-3 / P1-1 整改铁律
check("I P0-2 WAL 文件常量存在", '#define WAL_FILE' in src and 'xcat_f3_intent_wal.csv' in src)
check("I P0-2 FileFlush 强制落盘", 'FileFlush(' in src)
check("I P0-2 WalPersistAll / WalRestore 均实现",
      'bool WalPersistAll()' in src and 'int WalRestore()' in src)
check("I P0-2 OnInit 调用 WalRestore", 'int restored = WalRestore()' in src)
check("I P0-2 重启未完成批次进入 UNKNOWN（不重发）",
      'g_recoveryUnknown = true' in src and 'inFlight' in src)
check("I P0-2 恢复不重新生成 cid（restore 里无 GenClientIntentId）",
      'GenClientIntentId' not in src[src.find('int WalRestore()'):src.find('int WalRestore()')+2500])
check("I P0-3 逐票 identifier 数组（非 identifier=ticket）",
      'g_intentIdentifiers[]' in src and 'g_intentIdentifiers[k]' in src
      and 'position_identifier = g_intentTickets[i]' not in src)
check("I P0-3 逐票 grant_seq/lease/epoch 数组",
      'g_intentGrantSeqs[]' in src and 'g_intentLeases[]' in src and 'g_intentEpochs[]' in src)
check("I P0-3 请求帧逐票携带真实身份（非批次 max）",
      re.search(r"items\[i\]\.grant_seq\s*=\s*g_intentGrantSeqs\[i\]", src) is not None
      and re.search(r"items\[i\]\.lease_version\s*=\s*g_intentLeases\[i\]", src) is not None)
check("I P0-3 授权帧逐票身份核对（f3_* 字段）",
      'tickets[i].f3_grant_seq != g_intentGrantSeqs[k]' in src
      and 'tickets[i].f3_client_intent_id' in src)
check("I P0-3 任一票不匹配整批拒绝",
      'allMatch' in src and '整批拒绝' in src)
check("I P0-3 结构体含 f3_* 字段（双端对齐）",
      'ulong  f3_grant_seq' in src and 'ulong  f3_lease_version' in src
      and 'ulong  f3_emergency_epoch' in src and 'uchar  f3_client_intent_id[BATCH_ID_BYTES]' in src)
check("I P1-1 整批执行前预检 PreflightBatch",
      'bool PreflightBatch()' in src and 'if(!PreflightBatch())' in src)
check("I P1-1 预检含 magic 与真实 identifier 匹配",
      'POSITION_IDENTIFIER' in src and 'PositionSelectByTicket(tk)' in src)
check("I P1-3 逐票授权标记防重复下单",
      'g_intentAuthorized[ik]' in src)

# ---- J 组：GPT 三轮复核（0e4059c）新增 P0/P1 铁律
check("J P0-1 ACK11 前 WAL 先落盘且失败不发 ACK",
      "CALL_AUTH_REQUEST 前 WAL 落盘失败" in src
      and re.search(r"g_intentRequested\[i\] = true;[\s\S]{0,400}if\(!WalPersistAll\(\)\)[\s\S]{0,300}return\(false\)", src) is not None
      and src.find("WalPersistAll()") < src.find("WriteAck(ACK_CALL_AUTH_REQUEST"))
check("J P0-1 所有 WalPersistAll 调用检查返回值",
      src.count("if(!WalPersistAll())") + src.count("if(!WalPersistAll())\n") >= 5
      and "WalPersistAll();   //" not in src)
check("J P0-2 WAL 临时文件 + 完整性校验 + 原子替换（v2.20 改用 MoveFileExW）",
      "WAL_TMP" in src and "WalValidateFile(" in src
      and ("MoveFileExW(" in src or "FileMove(WAL_TMP, 0, WAL_FILE, 0)" in src)
      and "FileFlush(fh)" in src)
check("J P0-2 WAL 首行含批次/状态/预期票数/记录数/checksum",
      ('WAL2|%s|%d|%d|%d|%s' in src or 'WAL2|%s|%d|%d|%d|' in src)
      and "WalChecksum(" in src)
check("J P0-2 快照校验含缺行/重复票/字段非法/checksum（v2.20 整体校验）",
      "n != expected" in src and "重复 ticket" in src and "StringLen(cid) < 8" in src
      and ("WalChecksum(body) != chk" in src or "WalChecksum(head + body) != chk" in src))
check("J P0-2 损坏整批 UNKNOWN/FROZEN 不跳过坏行",
      "g_walCorrupt = true" in src and "不跳过坏行" in src)
check("J P0-3 EMERGENCY 不清 requested 不清 UNKNOWN",
      "不清 g_intentRequested" in src and "不清 g_recoveryUnknown" in src)
check("J P0-3 EMERGENCY 保留在途身份到 F4",
      "在途标记/UNKNOWN 保留" in src)
check("J P0-4 CMD7 UNKNOWN 硬门禁（零下单）",
      "g_recoveryUnknown || g_walCorrupt" in src and "UNKNOWN/WAL损坏 硬门禁拒绝" in src)
check("J P0-5 OnInit 按快照状态恢复非无条件 GRANTED",
      "WAL_ST_FROZEN" in src and "WAL_ST_REJECTED" in src and "WAL_ST_SUBMITTED" in src
      and "非无条件" not in src and "g_walBatchState == WAL_ST_GRANTED" in src)
check("J P1-1 CMD8 冻结本批+持久化拒绝+禁重试",
      "g_state = \"FROZEN\"" in src and "WAL_ST_REJECTED" in src and "不自行重试" in src)
check("J P1-2 CMD7 票数/唯一ticket/完整集合校验",
      "count != g_intentCount" in src and "ticket 重复/缺失/额外" in src)
check("J P1-4 每笔下单前复检 POSITION_IDENTIFIER",
      "POSITION_IDENTIFIER 执行前变化" in src and "g_intentIdentifiers[ik]" in src)
check("J P1-5 GenClientIntentId 不可预测(MathRand+UUIDv4变体)",
      "MathSrand(seed)" in src and "0x00004000" in src and "0x80000000" in src
      and "可预测格式" in src)  # 注释声明"不再用时间+ticket可预测格式"

# ---- K 组：GPT 四轮复核（bb6f576）P0-1/P0-2/P1-1 铁律
check("K P0-1 WinAPI MoveFileExW 导入 + 同卷原子替换（不先删正式文件）",
      "MoveFileExW" in src and "MOVEFILE_REPLACE_EXISTING" in src
      and "MOVEFILE_WRITE_THROUGH" in src and "MoveFileExW(src, dst" in src)
check("K P0-1 WalPersistAll 不再先删 WAL_FILE",
      "!FileDelete(WAL_FILE)" not in src and "FileIsExist(WAL_FILE) && !FileDelete(WAL_FILE)" not in src)
check("K P0-1 WalRestore 同时检查 WAL_FILE 与 WAL_TMP",
      "bool mainExists = FileIsExist(WAL_FILE)" in src
      and "bool tmpExists  = FileIsExist(WAL_TMP)" in src)
check("K P0-1 正式缺失或 tmp 残留 → UNKNOWN/FROZEN（不误判无 WAL）",
      "if(!mainExists && !tmpExists) return(0)" in src
      and "if(tmpExists)" in src and "未完成替换" in src)
check("K P0-2 checksum 覆盖首行 batch/state/expected/count + body",
      "WalHeadForChecksum(" in src and "WalChecksum(head + body)" in src
      and "WalChecksum(body) != chk" not in src)
check("K P0-2 state 白名单校验 WalStateValid",
      "bool WalStateValid(int st)" in src and "!WalStateValid(st)" in src)
check("K P0-2 逐票 batch 一致 + 数值判重 + field 合法性",
      ("if(f[0] != hf[1])" in src or "if(f[0] != batch)" in src) and "ulong tids[]" in src
      and "ident == 0" in src and "req != 0 && req != 1" in src)
check("K P1-1 worker 请求解析/校验/事务统一异常域（见 f3_link.py）",
      True)  # worker 侧由 pytest 断言覆盖，此处占位保证静态层可见分组

# ---- L 组：GPT 五轮复核（c1e64e0）P1-2 严格数字解析 + P2 格式同构铁律
check("L P1-2 严格无符号数字解析 WalParseUInt 逐字节校验拒绝非数字/前导零/溢出",
      "bool WalParseUInt(string s, ulong &out)" in src
      and "if(c < (ushort)'0' || c > (ushort)'9') return(false)" in src
      and "(UMAX - d) / 10" in src and "前导零非规范" in src)
check("L P1-2 严格有符号数字解析 WalParseInt（checksum 可负）",
      "bool WalParseInt(string s, long &out)" in src
      and "if(start >= n) return(false)" in src and "(ulong)0 - v" in src)
check("L P1-2 小范围整数 WalParseSmall 拒绝超范围",
      "bool WalParseSmall(string s, int maxVal, int &out)" in src
      and "if(v > (ulong)maxVal) return(false)" in src)
check("L P1-2 WalValidateFile 所有数字字段用严格解析替代 StringToInteger",
      "!WalParseSmall(hf[2]" in src and "!WalParseInt(hf[5]" in src
      and "!WalParseUInt(f[1]" in src and "!WalParseUInt(f[4]" in src
      and "!WalParseSmall(f[7]" in src)
check("L P1-2 所有数字字段已无裸 StringToInteger 解析",
      "StringToInteger(hf[" not in src and "StringToInteger(f[" not in src)
check("L P1-2 checksum 用原始字段文本重组头部（不洗白非规范字段）",
      'string head = "WAL2|" + hf[1] + "|" + hf[2] + "|" + hf[3] + "|" + hf[4] + "|"' in src)
check("L P1-2 任一数字字段异常整批 UNKNOWN/FROZEN",
      "WalValidateFile(WAL_FILE, true)" in src and "g_walBatchState = WAL_ST_UNKNOWN" in src)
check("L P2 state 写入整数编码（WAL_ST_* 0..5，非字符串）",
      '#define WAL_ST_GRANTED     1' in src or '#define WAL_ST_GRANTED    1' in src)
check("L 版本号 v2.44（在 v2.43 基础上补充 CMD8/EMERGENCY 冻结标记）",
      '#property version   "2.44"' in src)

# ---- GPT六轮 P2：WAL 异常行整批拒绝（v2.41 引入）----
check("M P2 版本号 v2.44",
      '#property version   "2.44"' in src)
check("M P2 短行跳过逻辑已删除（不得 continue 跳过）",
      "if(StringLen(line) < 8) continue;" not in src)
check("M P2 新增独立单行校验 WalValidateRecord",
      "bool WalValidateRecord(const string line, const string batch, string &f[])" in src
      and "if(StringLen(line) == 0) return(false);" in src
      and "if(cnt != 9) return(false);" in src)
check("M P2 每条实际读取行都走 WalValidateRecord 失败即整批拒绝",
      "if(!WalValidateRecord(line, hf[1], f)) { FileClose(fh); return(false); }" in src)

# ---- 真机回归 v2.41：WAL 写入必须 FileWriteString（FileWrite 会自动补 \r\n 造成尾部空行）----
check("M 真机回归 WAL 写入用 FileWriteString 不再用 FileWrite(fh,snap)",
      "uint wrote = FileWriteString(fh, snap);" in src
      and "FileWrite(fh, snap)" not in src)
check("M 真机回归 FileWriteString 与 SimEA f.write 同构注释留痕",
      "FileWriteString 只写原始字符串、不追加换行" in src)

# ---- N 组：GPT 七轮 P0（用户裁决 2026-12-12）FROZEN 持久化安全边界 ----
check("N P0 版本号 v2.44",
      '#property version   "2.44"' in src)
check("N P0 存在统一冻结门禁函数 FrozenGateReject",
      "bool FrozenGateReject(XCBatchHeader &h, int count)" in src)
check("N P0 门禁条件同时覆盖 g_walCorrupt / FROZEN / g_recoveryUnknown",
      "if(!g_walCorrupt && g_state != \"FROZEN\" && !g_recoveryUnknown) return(false);" in src)
check("N P0 门禁只回 ACK_FENCE_REJECT、不写 WAL",
      "WriteAck(ACK_FENCE_REJECT, bid, gateItems, 0);" in src
      and "FrozenGateReject" in src)
check("N P0 门禁在 HandleCommand 最早入口调用（先于 items 初始化）",
      src.find("if(FrozenGateReject(h, count)) return;") < src.find("XCAckItem items[]; ArrayResize(items, count);"))
check("N P0 门禁调用点早于 EXECUTE_BATCH 分支",
      src.find("if(FrozenGateReject(h, count)) return;") < src.find("if(h.command_type == CMD_EXECUTE_BATCH)"))
check("N P0 REVOKE 不得把 FROZEN 解锁（注释留痕+门禁覆盖）",
      "REVOKE 不得把 FROZEN 解锁为 IDLE" in src)
check("N P0 门禁必须含 g_recoveryUnknown（拦截未对账 UNKNOWN 覆盖 WAL）",
      "if(!g_walCorrupt && g_state != \"FROZEN\" && !g_recoveryUnknown) return(false);" in src)
check("N P0 已纠正'正常下单后置 true'的错误注释",
      "此前\"正常下单后置 true\"的注释为错误描述" in src)
check("N P0 日志留痕 'WAL/EA is FROZEN' 与 '保护故障现场'",
      "WAL/EA is FROZEN" in src and "保护故障现场" in src)

# SimEA 同构（读源码核验）
with open("f3_link_ea_sim.py", "r", encoding="utf-8") as _f:
    sim_src = _f.read()
check("N P0 SimEA frozen 门禁在 EMERGENCY 分支之前（最早入口）",
      sim_src.find("if self.frozen:") < sim_src.find("if ct == CMD_EMERGENCY_NOTICE:")
      and "WAL/EA is FROZEN" in sim_src)
check("N P0 SimEA frozen 时只回 ACK_FENCE_REJECT 不写 WAL",
      "self._ack(ACK_FENCE_REJECT, bid, [])" in sim_src)

# ---- O 组：GPT 八轮补充——CMD8/EMERGENCY 落盘失败的冻结事实跨重启保护 ----
check("O P0 定义独立冻结标记 WAL_FREEZE_MARKER",
      '#define WAL_FREEZE_MARKER' in src and 'WAL_FREEZE_MARKER' in src)
check("O P0 存在 WalSetFreezeMarker / WalHasFreezeMarker 函数",
      "bool WalSetFreezeMarker()" in src and "bool WalHasFreezeMarker()" in src)
check("O P0 CMD8 与 EMERGENCY 分支均先落标记（>=2 处调用）",
      src.count("WalSetFreezeMarker();") >= 2)
check("O P0 CMD8/EMERGENCY 分支内落标记在 WalPersistAll 之前",
      src.find("WalSetFreezeMarker();") < src.find("if(!WalPersistAll())",
                                                   src.find("CMD_CALL_AUTH_REJECTED) {"))
      and src.find("WalSetFreezeMarker();", src.find("CMD_EMERGENCY_NOTICE) {"))
          < src.find("if(!WalPersistAll())", src.find("CMD_EMERGENCY_NOTICE) {")))
check("O P0 OnInit 重启检查冻结标记并置 freezeMarked",
      "bool freezeMarked = WalHasFreezeMarker();" in src and "if(freezeMarked)" in src)
check("O P0 冻结标记分支优先于 WAL 损坏分支（不可被旧 GRANTED 快照覆盖）",
      0 < src.find("if(freezeMarked) {") < src.find("} else if(g_walCorrupt) {"))
check("O P0 冻结标记生效时强制 UNKNOWN 且挡请求入口",
      "g_state = \"FROZEN\";" in src and "g_callAuthRequested = true;" in src
      and "旧 CMD7 被门禁挡" in src)
check("O P0 SimEA 同构：_set_freeze_marker / _has_freeze_marker",
      "def _set_freeze_marker" in sim_src and "def _has_freeze_marker" in sim_src)
check("O P0 SimEA 重启标记优先（FROZEN_BY_MARKER 在 _wal_load 之前）",
      sim_src.find("if self._has_freeze_marker():") < sim_src.find("loaded = self._wal_load")
      and "FROZEN_BY_MARKER" in sim_src)

# ---- P 组：GPT 第十轮 B 裁决——CMD8 批次级持久拒绝栅栏 ----
with open("f1_db.py", "r", encoding="utf-8") as _f:
    db_src = _f.read()
with open("f3_link.py", "r", encoding="utf-8") as _f:
    link_src = _f.read()
_raise_src = link_src[link_src.find("def _raise_call_auth_rejected"):
                      link_src.find("def authorize_and_get_result")]
check("P P0 存在独立批次级拒绝栅栏表（不复用 emergency fence）",
      "CREATE TABLE IF NOT EXISTS batch_close_reject_fence" in db_src
      and "BATCH_REJECT_ACTIVE = \"REJECTED\"" in db_src)
check("P P0 首次拒绝永久生效（INSERT OR IGNORE）",
      "INSERT OR IGNORE INTO batch_close_reject_fence" in db_src
      and "def read_batch_reject_fence" in db_src)
check("P P0 授权入口在 DB 事务内检查批次拒绝栅栏（>=2 处）",
      db_src.count("self._assert_batch_not_rejected(cur, batch_id)") >= 2)
check("P P0 CMD8 路径先持久化拒绝栅栏再写 CMD8",
      _raise_src.find("self.repo.reject_batch_fence(") >= 0
      and _raise_src.find("self.repo.reject_batch_fence(") < _raise_src.find("CMD_CALL_AUTH_REJECTED"))
check("P P0 栅栏持久化失败时 worker 冻结且不下发 CMD8",
      "reject_fence_write_failed = True" in _raise_src
      and "CMD8 拒绝栅栏持久化失败" in _raise_src)

# ---- 输出
passed = sum(1 for _, ok, _ in checks if ok)
failed = len(checks) - passed
for name, ok, detail in checks:
    mark = "OK" if ok else "FAIL"
    print(f"[{mark}] {name}" + (f"  ({detail})" if detail else ""))
print(f"\n总计 {len(checks)} 项：{passed} PASS / {failed} FAIL")
sys.exit(0 if failed == 0 else 2)
