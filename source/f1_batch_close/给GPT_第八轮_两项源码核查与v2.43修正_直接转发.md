# 给 GPT 复核 · 第八轮：两项源码核查 + v2.43 修正（直接转发用）

> 用法：全文复制粘贴或上传本文件，无需访问本地仓库/GitHub。
> 这是对你上一轮"只补充两个核查、不要重做整个 F3"要求的逐条回应。你要的是**实际代码**，本文件给出的都是源码原文与逐行核实结论，不是静态检查器的描述。
> 结论先行：**P1-2 当前实现安全（worker 无命令重发）；P1-1 发现真实缺口，已用 v2.43 最小修复。另纠正一处此前误导你的错误描述。**

---

## 〇、必须先纠正的一处错误描述（影响你上轮裁决的前提）

我上一轮报告写："`g_recoveryUnknown` 正常下单后会置 true，纳入门禁会破坏正常多批次流程"。**这是错的**，据此你给了"不包含 g_recoveryUnknown = 有条件通过"。事实核实如下（MQL5 全部 4 处置 true + 唯一 1 处置 false）：

```
mq5:1103   下单后 WAL 落盘失败 → g_recoveryUnknown=true      （异常，非正常完成）
mq5:1225   重启 WAL 损坏 → FROZEN + unknown=true             （异常）
mq5:1243   重启 FROZEN/REJECTED 快照 + 在途 → unknown=true   （异常）
mq5:1249   重启 SUBMITTED/已授权/在途 → state=SUBMITTED + unknown=true （异常）
mq5:859    EXECUTE_BATCH 入口：g_recoveryUnknown=false       （唯一清除处）
```

**没有任何一处是"正常下单完成"置 true**。正常下单成功走 mq5:1096-1105：`g_state="SUBMITTED"`、`WAL_ST_SUBMITTED`，只有 `WalPersistAll()` 失败才置 true。SimEA 同构（sim:555 落盘失败才 true；sim:363/368/389/401 仅重启异常路径）。
所以把它纳入门禁**不会**误伤正常多批次——这推翻了上轮"有条件通过"的前提，请据此重判。

## 一、P1-1（g_recoveryUnknown 与损坏 WAL 保护）— 发现真实缺口，已修

我按你的验收要求逐条查了"正常已完成 vs 真 UNKNOWN 未对账"是否有独立状态变量辅助区分。结论：**有 —— 就是 `g_walCorrupt` + `g_state` + `g_recoveryUnknown` 三者组合**，但第七轮门禁只用了前两者，漏了第三者，构成缺口：

```
场景 A（真机已实测）：WAL 完好、快照 state=SUBMITTED(5) → 重启后 mq5:1249
   g_state="SUBMITTED", g_recoveryUnknown=true, g_walCorrupt=false
第七轮门禁 FrozenGateReject（mq5:814，修复前）：
   if(!g_walCorrupt && g_state != "FROZEN") return(false);
   → g_walCorrupt=false 且 state≠FROZEN ⇒ 不拦截
随后新批次 EXECUTE_BATCH 进入 mq5:859 把 unknown 清 false，并重写 WAL
⇒ 未完成对账的 UNKNOWN WAL 被新批次覆盖（违反你验收要求 2、4）
```

注意：CMD7 下单硬门禁（mq5:941 `if(g_recoveryUnknown || g_walCorrupt)`）只挡下单，挡不住 EXECUTE_BATCH 写 WAL——正是你指出的"不能只在 CMD7 拦截"。你上轮的判定成立。

### v2.43 修复（最小改动，三处代码原文）

**① MQL5 `XCAT_F3_LinkExecutor.mq5`（版本 2.42 → 2.43）**

```mql5
bool FrozenGateReject(XCBatchHeader &h, int count) {
   if(!g_walCorrupt && g_state != "FROZEN" && !g_recoveryUnknown) return(false);
   ...
   WriteAck(ACK_FENCE_REJECT, bid, gateItems, 0);
   g_lastAppliedSeq = h.command_seq;
   Print("XCAT F3: EXECUTE_BATCH/command rejected: WAL/EA is FROZEN ... 保护故障现场, 不覆盖损坏 WAL");
   return(true);
}
```
调用点不变（`HandleCommand` 最早入口，`if(FrozenGateReject(h,count)) return;`）。注释同步纠正了"正常下单后置 true"的错误，并写明与 CMD7 门禁的职责分离。

**② SimEA `f3_link_ea_sim.py`（同构）**

```python
# 门禁从"仅 self.frozen"扩展为"self.frozen or self.unknown_recovering"
if self.frozen or self.unknown_recovering:
    self._ack(ACK_FENCE_REJECT, bid, [])
    self._log("... rejected: WAL/EA is FROZEN — 保护故障现场, 不覆盖损坏 WAL")
    return
```
位于 `_handle` 最早入口（EMERGENCY 之前）。`unknown_recovering` 仅在重启异常/落盘失败置 true，正常批次恒 false。

**③ 静态校验 `f3_link_ea_check.py` N 组**：断言从"门禁不含 g_recoveryUnknown"反转为"门禁必须含 g_recoveryUnknown"，并新增"错误注释已纠正"断言。

### 你的四条验收要求逐条对应

1. 正常已完成批次允许下一批次 → `test_H3` 验证：正常 EXECUTE_BATCH 后 unknown=false，下一批次正常放行（PASS）。
2. 真 UNKNOWN 未对账禁止新批次覆盖 → `test_H/H2` 验证：WAL 完好的 SUBMITTED+UNKNOWN 下，EXECUTE_BATCH 及各命令全部被拒、旧 WAL 逐字节不变（PASS）。
3. FROZEN/WAL 损坏禁止自动重建 → 第七轮 A~G 13 项保持通过（本轮未破坏）。
4. 完成对账后才进入下一批次 → 门禁拒绝时只回 ACK_FENCE_REJECT、不清 unknown；解除仍只能走显式人工恢复流程（operator 清现场+重启），EA 内部无自动清除路径。

## 二、P1-2（g_lastAppliedSeq 拒绝时推进）— 当前实现安全，请确认协议语义

实际代码与调用链（原文）：

```
mq5:830-840  HandleCommand 开头：
   if(h.command_seq <= g_lastAppliedSeq) { Print("stale ... skip"); return; }   // stale 检查在前
   ...
   if(FrozenGateReject(h, count)) return;    // 门禁在后，内部 mq5:820-821：
       WriteAck(ACK_FENCE_REJECT, bid, gateItems, 0);   // 先回执
       g_lastAppliedSeq = h.command_seq;                // 再推进
f3_link.py:136-166  _wait_ack：轮询 ACK 区，只等 wanted ack_type；checksum/torn/stale 读异常时 sleep 重试，不重发命令
f3_link.py:474-479  emergency：单次 _cw.write(CMD_EMERGENCY_NOTICE) → _wait_ack(ACK_FENCE_REJECT)；无重发
f3_link.py:481-483  revoke：单次写，不读 ACK
```

逐条回答你的四个追问：
- Worker 是否收到明确拒绝 ACK？→ 收到：门禁先 `WriteAck(ACK_FENCE_REJECT)`。真机场景 B 证据 `got=[2,3,11,8]` 中 `8` 即此帧。
- Worker 是否标记终态？→ `_wait_ack` 见到 wanted 的 ACK_FENCE_REJECT 立即 return，命令视为完成，不再重试。
- ACK 丢失重发同序号会怎样？→ **当前 worker 根本没有命令重发机制**（`_cw.write` 单次，无 retry 循环）。真丢 ACK 只会让 `_wait_ack` 超时 fail-closed，不会产生"EA 消费序号、worker 以为未完成"的不一致。
- EA 重启序号如何恢复？→ mq5:1204-1210 从共享内存 ACK 区现值恢复 `g_ackResultSeq`（单调递增、绝不归零）；命令侧 `g_lastAppliedSeq` 为新会话内存态，配合 worker 单次写语义不依赖跨重启重发。

**你的原则**："只有拒绝结果可靠交付、或协议保证拒绝命令不会重试时，才可安全消费序号。" → 当前满足第二条（协议保证不重试）。请明确确认这一语义即可签字。

## 三、ACK_FENCE_REJECT 终态判断（你上轮第三项）

逐条核对：`_wait_ack(ACK_FENCE_REJECT)` 见 wanted 帧即 return → 视为"本命令明确拒绝、终态、不再重发、不新建授权、不等待永不来的 ACK_PERSISTED"。真机场景 B 的 dry-run 报 FAIL 是因为脚本期待 ACK_RESULT(4) 握手，实际收到 8——这是 fail-closed 的正确表现，非缺陷。此路径判定通过。

## 四、244 项结果如何看待

同意这些都是我做的结果、非你独立重跑。本轮 v2.43 结果：新回归 `test_f3_frozen_gate.py` **16/16**；主目录全量 **209 passed**；静态校验 **115/115**；MetaEditor 编译 **0 error / 0 warning**（ex5 51972B，21:26:37）。原损坏 WAL 292B 备份 `sceneB_corrupted_ORIGINAL_292B.csv` 原样保留，未覆盖未清理。

## 五、本轮未做（边界声明）

未重载真机、未跑场景 C~I、未 live、未改快车道 v1、未推送任何公开仓库。v2.43 ex5 已部署到终端 Experts 目录（v2.42 已备份），但**等你签字后才重载**。

## 六、请逐条判定

1. 〇节错误描述纠正是否接受？是否据此把上轮 P1-1"有条件通过"改判？
2. P1-1 缺口认定是否成立？v2.43 把 `g_recoveryUnknown` 纳入最早入口门禁是否是正确的边界（而不是新状态变量）？
3. 四验收要求是否全部满足？"完成对账后进入下一批次 = 显式人工恢复"是否符合你的"既有恢复规则"？
4. P1-2：worker 无命令重发机制是否已足够支撑"安全消费拒绝序号"？还需不需要额外改动？
5. 是否批准关闭 F3-BUG-01，并允许重载 v2.43 后继续场景 C~I？
