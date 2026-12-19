# 给 GPT 复核 · 第七轮：FROZEN 持久化安全边界修复（直接转发用）

> 用法：把本文件全文复制粘贴给 GPT，或直接上传本文件。 GPT 无需访问本地仓库或 GitHub。
> 这是 F3 方案 C 真机八景验证过程中的一个 P1 缺陷修复，用户裁决"先修复冻结门禁，再继续场景 C~I"。
> 未改快车道 v1、未 live、未重载真机。请按文末清单逐条判定。

---

## 背景（一句话）

F3 采用"EA 临界点 ACK11 → worker 单事务裁决 → CMD7 授权 → EA OrderSendAsync"方案。
真机场景 B（WAL 尾部追加短垃圾行）中，EA 重启正确进入 FROZEN+UNKNOWN 且零下单，但随后 worker 的 `EXECUTE_BATCH` 仍被 EA 接受，**把损坏 WAL 覆盖成了看起来正常的新批次**。用户裁决：这是持久化安全边界缺陷（P1），FROZEN 不只禁止下单，还必须禁止任何覆盖故障现场的写操作。

## 用户裁决要点（原话提炼）

1. 必须区分"禁止下单"（已成立，authorized=0）与"禁止覆盖损坏证据"（已突破）。第二项不能因第一项成立就视为安全。
2. FROZEN 下禁止：接受 EXECUTE_BATCH、创建新批次、重建/初始化 WAL、覆盖原 WAL、删除清理现场文件、通过新批次把 FROZEN 重置为 GRANTED。
3. 门禁必须在最近入口、且在任何 WAL 创建/截断/覆盖之前；不能只在 OrderSendAsync 前。
4. 所有可能重置状态的入口必须服从同一冻结门禁。
5. 损坏 WAL 原字节保留，记录原因/batch_id/路径/时间，恢复必须显式人工确认。

## 缺陷根因（代码级，修复前）

| 入口 | 位置 | 问题 |
|---|---|---|
| CMD_EXECUTE_BATCH | mq5:816 | 无任何 FROZEN 检查，执行 `g_recoveryUnknown=false` + `WalPersistAll()` 覆盖现场 |
| CMD_REVOKE | mq5:1115 | 直接 `g_state="IDLE"`，可把 FROZEN 解锁 |
| CMD_EMERGENCY / CMD_CALL_AUTH_REJECTED | mq5:1083/1102 | FROZEN 下重复到达仍重写 WAL |
| SimEA | sim:423 | frozen 检查在 EMERGENCY 分支之后，损坏恢复态未纳入最早入口 |

6 个 WAL 写入点（719/859/894/1072/1089/1107）：除 719 在 GRANTED 门禁后，其余全在 HandleCommand 命令分支内。

---

## 修复实现（关键代码原文，可直接审）

### A. MQL5 `XCAT_F3_LinkExecutor.mq5`（版本 2.41 → 2.42）

新增统一门禁函数，置于 `HandleCommand` 最早入口（早于 `items` 初始化、早于所有命令分支）：

```mql5
bool FrozenGateReject(XCBatchHeader &h, int count) {
   if(!g_walCorrupt && g_state != "FROZEN") return(false);
   string bid = ArrToStr(h.batch_id, BATCH_ID_BYTES);
   XCAckItem gateItems[]; ArrayResize(gateItems, count);
   for(int z = 0; z < count; z++) ZeroMemory(gateItems[z]);
   // 只回执 ACK_FENCE_REJECT：让 worker 明确 fail-closed, 不静默超时。
   // 绝不写 WAL、绝不重置 g_recoveryUnknown/g_state/g_batchId、绝不删 TMP。
   WriteAck(ACK_FENCE_REJECT, bid, gateItems, 0);
   g_lastAppliedSeq = h.command_seq;
   Print("XCAT F3: EXECUTE_BATCH/command rejected: WAL/EA is FROZEN (type=",
         (int)h.command_type, ", batch=", bid, ") — 保护故障现场, 不覆盖损坏 WAL");
   return(true);
}

void HandleCommand(XCBatchHeader &h, XCBatchTicket &tickets[], int count) {
   if(h.command_seq <= g_lastAppliedSeq) { ... return; }   // stale 检查（原有）

   // GPT 七轮 P0：最早入口统一冻结门禁
   if(FrozenGateReject(h, count)) return;                   // 早于 items 初始化 / 所有分支

   XCAckItem items[]; ArrayResize(items, count);
   ...
   if(h.command_type == CMD_EXECUTE_BATCH) { ... }          // 门禁之后，FROZEN 下不可达
```

`CMD_REVOKE` 分支留痕（虽然门禁已令其不可达）：

```mql5
if(h.command_type == CMD_REVOKE) {
   // GPT 七轮 P0：FROZEN 下本分支不可达——HandleCommand 顶部 FrozenGateReject
   // 已在任何状态重置之前无条件 return。REVOKE 不得把 FROZEN 解锁为 IDLE。
   g_state = "IDLE";
   ...
}
```

关键设计取舍：**门禁条件刻意不含 `g_recoveryUnknown`**。该标志正常下单后会置 true（mq5:1073），若纳入门禁会拒绝正常下一批次，属扩大整改范围；UNKNOWN 场景零下单已由 CMD7 分支（mq5:911 `g_recoveryUnknown||g_walCorrupt`）硬门禁保证，两层职责分离。损坏场景由 `g_walCorrupt`（重启即从损坏 WAL 置起，且无任何清除路径）覆盖。

### B. SimEA `f3_link_ea_sim.py`（同构）

把 `if self.frozen:` 门禁从 EMERGENCY 分支之后提到 `_handle` 最早入口：

```python
def _handle(self, cmd):
    ...
    # GPT 七轮 P0：持久化冻结门禁, 与 MQL5 FrozenGateReject 同构。
    # 只回 ACK_FENCE_REJECT 让 worker fail-closed, 绝不写 WAL、不清现场、不重置状态。
    # 注意: 单独的 unknown_recovering(场景A SUBMITTED 重启)不拦新批次——与 MQL5 一致,
    #       本门禁只看 frozen; 损坏场景 simulate_restart 已同时置 frozen=True。
    if self.frozen:
        self._ack(ACK_FENCE_REJECT, bid, [])
        self._log("... rejected: WAL/EA is FROZEN — 保护故障现场, 不覆盖损坏 WAL")
        return

    if ct == CMD_EMERGENCY_NOTICE:   # 门禁之后
        ...
```

### C. 静态校验 `f3_link_ea_check.py` 新增 N 组 11 项铁律

版本号 v2.42；门禁函数存在；条件同时覆盖 `g_walCorrupt` 与 FROZEN；只回 ACK_FENCE_REJECT 不写 WAL；调用在 HandleCommand 最早入口（先于 items 初始化）；调用点早于 EXECUTE_BATCH 分支；REVOKE 不得解锁（注释留痕+门禁覆盖）；门禁不含 `g_recoveryUnknown`；日志留痕；SimEA 门禁在 EMERGENCY 之前且只回 ACK_FENCE_REJECT。

---

## 验证结果

### 回归测试 A~G（`test_f3_frozen_gate.py`，13 项全 PASS）

| 用例 | 用户要求 | 结果 |
|---|---|---|
| A | 正常状态允许合法 EXECUTE_BATCH | PASS |
| B | FROZEN 收到 EXECUTE_BATCH 必须拒绝 | PASS（只回 ACK_FENCE_REJECT=8，无 ACK_PERSISTED=2） |
| C | 拒绝后原 WAL 逐字节不变 | PASS |
| D | 拒绝后原 batch_id 不变 | PASS |
| E | 拒绝后状态仍 FROZEN | PASS |
| F | 重启后仍冻结，不能通过新批次绕过 | PASS |
| G | CMD/WAL/状态恢复无间接绕过（REVOKE/GRANT/EMERGENCY/CALL_AUTH） | PASS |

### 全量

- `test_f3_frozen_gate.py` 13/13；F3 全部 `test_f3_*.py` 111 passed
- 主目录 206 passed + 交付子目录 38 passed = 244 pytest
- 静态校验 **114/114**（原 103 + 11 N 组）
- MetaEditor v2.42 编译：`0 errors, 0 warnings`，ex5 51046B

### WAL 覆盖前后证据对照（MT5 `MQL5/Files/_f3_mt5_backup_20261212/`）

| 文件 | 大小 | 说明 |
|---|---|---|
| `sceneB_corrupted_ORIGINAL_292B.csv` | 292B | 覆盖前损坏 WAL 原始字节（合法 290B + `x\n`，尾部 hex `...0D-0A-78-0A`，与真机现场一致） |
| `sceneB_before_corrupt.csv` | 290B | 破坏前合法版 |
| `sceneB_after_overwrite_by_dryrun.csv` | 290B | v2.41 缺陷现场（被新批次覆盖后） |

### "无其他覆盖入口"确认

- MQL5 全部 6 个 `WalPersistAll()` 写入点：719 在 GRANTED 门禁后，859/894/1072/1089/1107 全在 HandleCommand 命令分支内 → 统一被最早入口门禁覆盖；
- `FileDelete(WAL_TMP)` 仅在 `WalPersistAll()` 内部（453），同样只在上述路径可达；
- `WalRestore()`（592）只读不写；
- `g_walCorrupt=true` 后无任何代码路径清除它（仅初始化为 false）；
- SimEA 所有 `_wal_persist()` 调用点均在 frozen 门禁之后。

---

## 请 GPT 逐条判定（复核清单）

1. 用户裁决的 6 条 FROZEN 规则，本修复是否全部满足？有无遗漏入口？
2. 门禁放在 `HandleCommand` 最早入口、条件 `g_walCorrupt || g_state=="FROZEN"`，是否是正确的最小充分边界？
3. "不含 `g_recoveryUnknown`" 的取舍是否正确？CMD7 分支硬门禁（911行）能否独立挡住 UNKNOWN 场景下单？
4. 回 `ACK_FENCE_REJECT` 而非静默丢弃，是否会引入 worker 侧状态不一致？（worker 会走 CMD8 闭环）
5. `g_lastAppliedSeq = h.command_seq` 在门禁内推进，是否会误伤后续合法重发？
6. A~G 测试是否真正覆盖了用户要求的每一条？有无可被绕过的场景未测？
7. 是否还有 EA 内部自动清除/覆盖损坏 WAL 的入口未被门禁覆盖？
8. 本轮是否可以判定 F3-BUG-01 关闭，从而继续真机场景 C~I？

> 注意：本轮为定向修复，未扩大范围、未重新设计 F3；场景 A/B 已通过的结论保留，但 F3-BUG-01 单独登记，不代表整个 F3 真机验收通过。真机尚未重载 v2.42。
