# F3 真机 MQL5 WAL 恢复取证档案（v2.41）

> 环境：从端 MT5 Terminal 246E8B84A8F83D7827343AB178213077 / 账号 40021868 / ETHUSD,H1
> EA：XCAT_F3_LinkExecutor v2.41，InpDryRun=true，InpMagic=47119999
> 日志：`MQL5/logs/20261212.log`（UTF-16）；备份目录 `MQL5/Files/_f3_mt5_backup_20261212/`
> 原则：逐场景取证，日志+WAL快照+控制台三者齐备才判定；未取证不称 PASS。

---

## 前置：v2.40 → v2.41 真机回归 bug 修复（真实发现）

- **现象**：v2.40 场景 A 首次跑，worker 等 ACK_PERSISTED(2) 超时，EA 回残留 CMD8，`issues=StaleResult got=[8×8]`。
- **根因**：MQL5 `FileWrite(FILE_TXT)` 在 snap 末尾自动追加 `\r\n`，snap 的 body 最后一行已带 `\n` → tmp 尾部出现 `\r\n\r\n`（多一个空行）。第六轮删除短行 skip 后，`WalValidateRecord` 把该空行判非法 → 落盘永远失败。SimEA 用 `f.write()` 不追加换行，故 pytest 未暴露——正是 GPT 反复警告的"Python 通过但 MQL5 不通过"的真实案例。checksum 经复算正确（纯 3 行 checksum 与 header 一致）。
- **修复**：`FileWrite` → `FileWriteString`（不追加换行，与 SimEA 逐字节同构），版本 v2.40 → v2.41；新增静态铁律 2 项。全量 193 pytest / 103 静态通过；MetaEditor v2.41 编译 0 error/0 warning（20:38:48，ex5 50922B）。
- **证据**：失败现场 tmp 备份 `xcat_f3_intent_wal.tmp.v240_fail` / `.v240_fail2`（尾部双 `\r\n\r\n`）；修复后 WAL 尾部 `ends_with_double_CRLF: False`。

---

## 场景 A：正常落盘 + 重启干净恢复 —— **PASS**

**取证时间**：2026-12-12 20:43~20:46

**1) dry-run 五步握手**（`python f3_link_mt5.py --count 3`）：
```
[OK] prepare(DB 仲裁)
[OK] EXECUTE_BATCH → ACK_PERSISTED（真机 EA）
[OK] commit + GRANT（真机 EA）
[OK] EA临界点请求 → 请求后DB裁决调用权（方案C）
[OK] CALL_AUTHORIZED → ACK_RESULT（真机 EA）
dry-run terminal_request_id 全为 0（未下单）: [0, 0, 0]
判定: PASS
```
- ACK 类型 `[2, 11, 4]`；`terminal_request_id=[0,0,0]`（零下单）；`client_intent_id` 三票唯一。
- 结果备份：`_f3_mt5_backup_20261212/sceneA_results.json`

**2) 落盘 WAL 快照**（备份 `sceneA_valid_wal.csv`，290B）：
```
WAL2|f3-mt5-1797079410|5|3|3|8156527605291058145
f3-mt5-...|700000|800000|6a020ca9-...|1|1|0|1|1
f3-mt5-...|700001|800001|15256055-...|1|2|0|1|1
f3-mt5-...|700002|800002|48c74f3a-...|1|3|0|1|1
```
- `ends_with_double_CRLF: False`（v2.41 修复生效）；
- 首行整数 state=5(SUBMITTED)、expected=3、count=3；3 行数据每行 9 字段；
- 逐票 `grant_seq`=1/2/3 各不相同，`requested=1 authorized=1`。

**3) 重启恢复日志**（20:46:04）：
```
F3LINK: WAL 恢复 3 票, 快照状态=5 → UNKNOWN（只核对, 不重发, 不重下单）
F3LINK Executor 启动 OK ... state=SUBMITTED ... walRestored=3 unknown=true
```
- `walRestored=3`：3 票身份正确恢复 ✓
- 无 `WAL 损坏 → FROZEN`：快照被正确解析 ✓
- `state=SUBMITTED`（快照 state=5 精确恢复）；`unknown=true` 为 SUBMITTED 批次的正确防重复语义（只核对不重发不重下单）✓

**判定**：PASS（协议预期内的 SUBMITTED→UNKNOWN 对账态）。

---

## 场景 B：WAL 尾部短垃圾行 → 整批 UNKNOWN/FROZEN —— **PASS**

**取证时间**：2026-12-12 20:47~20:52

**1) 破坏内容确认**（重启前，v2.41 应检出尾部短行不得跳过）：
- 当前 WAL 292B，逐行：`[1] WAL2|f3-mt5-1797079410|5|3|3|8156527605291058145`，`[2~4]` 三条合法数据行（9 字段），**`[5] x`（len=1，短垃圾行）**。
- 尾部字节 hex：`...0D-0A-78-0A`（合法 CRLF 结束后多一行 `x\n`）。
- 合法备份 `sceneB_before_corrupt.csv` 290B / 4 行（无第 5 行）。二者 diff 仅尾部 `x` 行。

**2) 重启恢复日志**（20:48:18.522）：
```
F3LINK: 恢复 ACK result_seq=0
F3LINK: WAL 快照损坏/不完整 → 整批 UNKNOWN/FROZEN（fail-closed, 不跳过坏行）
F3LINK: WAL 损坏 → FROZEN+UNKNOWN, 零执行（只走 F4 对账）
F3LINK Executor 启动 OK dry=true magic=47119999 state=FROZEN cmdPtr=... ackPtr=... walRestored=0 unknown=true
```
- ✓ `WAL 快照损坏/不完整 → 整批 UNKNOWN/FROZEN（不跳过坏行）`——尾部短行 `x` 被检出，未跳过；
- ✓ `state=FROZEN`、`unknown=true`；
- ✓ `walRestored=0`——损坏批次未被误恢复、未重新生成 cid。

**3) dry-run 零下单复验**（步骤5，20:51:59~20:52:01）：
- worker 侧脚本判定 **FAIL**：`LinkTimeout: 等待 ack_type={4} 超时; issues={'StaleResult'}; got=[2,3,11,8]`。
  - 说明：按"正常握手成功"设计的脚本在场景 B 本就不应成功；`got` 无 `4=ACK_RESULT`，符合 fail-closed 预期。
- EA 侧日志（关键）：
```
20:51:59.549 F3: EXECUTE_BATCH -> ACK_PERSISTED, batch=f3-mt5-1797079918 tickets=3 (WAL 已落盘)
20:52:00.546 F3: GRANT -> ACK_GRANTED, grant_seq=3 fence_epoch=0 (仍禁下单, 逐票 GRANT 已落 WAL)
20:52:00.573 F3LINK: 临界点发出 CALL_AUTH_REQUEST batch=f3-mt5-1797079918 tickets=3
20:52:01.529 F3LINK: CMD7 被 UNKNOWN/WAL损坏 硬门禁拒绝, 零下单（只走F4对账）
```
- ✓ **纵深防御成立**：即便新批次在 worker 侧裁决放行并下发 CMD7，EA 本地 UNKNOWN 硬门禁仍在临界点挡住下单。
- ✓ 全日志最后一条 `OrderSendAsync sent=...` 停留在 20:43:33（场景 A），dry-run 期间无新下单；新 WAL 数据行 `requested=1 authorized=0`。

**判定**：**场景 B 基础断言 PASS**（重启检出损坏 + 整批 FROZEN/UNKNOWN + 零下单硬门禁）；
**但本场景暴露 1 项 P1 缺陷 → 用户裁决必须修复后方可继续（见下）。不把 B 的通过解释为整个 F3 真机验收通过。**

### 缺陷登记 F3-BUG-01（P1，用户裁决 2026-12-12）：FROZEN 下 EXECUTE_BATCH 覆盖损坏 WAL

- **现象**：dry-run 准备阶段（EXECUTE_BATCH）在 FROZEN 状态下仍被 EA 接受，
  执行 `g_recoveryUnknown=false` + `WalPersistAll()`，把损坏现场覆盖为新批次
  f3-mt5-1797079918（state=1 GRANTED, authorized=0）。
- **安全边界**：零下单成立（CMD7 被 UNKNOWN 硬门禁挡住 ✓），
  但"禁止覆盖损坏证据 / 禁止通过新批次把 FROZEN 重置"这条持久化边界被突破。
- **根因**：MQL5 `HandleCommand` 的 `CMD_EXECUTE_BATCH`（816 行）无 FROZEN 检查；
  `CMD_REVOKE`（1115 行）可把 FROZEN 重置为 IDLE；EMERGENCY/REJECTED 重复到达也重写 WAL。
  SimEA 门禁在 EMERGENCY 分支之后，且损坏恢复态未纳入最早入口。
- **用户裁决**：FROZEN 是持久化安全边界，不只是下单开关。必须禁止新批次初始化、
  WAL 重建/覆盖、现场文件删除清理、状态重置；损坏 WAL 原字节必须保留，
  只能经显式人工恢复流程解除。A/B 已通过的测试结果保留，但缺陷须单独登记并修复。

**证据固定（修复前，20:57）**：备份目录 `MQL5/Files/_f3_mt5_backup_20261212/`：
- `sceneB_corrupted_ORIGINAL_292B.csv`——覆盖前损坏 WAL 原始字节重建（290B 合法 + `x\n`，
  尾部 hex `...0D-0A-78-0A` 与现场取证一致）；
- `sceneB_before_corrupt.csv`——合法版 290B；
- `sceneB_after_overwrite_by_dryrun.csv`——被覆盖后新批次 290B；
- `f3_wal_restart_evidence.checkpoint_20261212_2057.md`——本档案检查点。

### 修复与验证（v2.42，21:01~21:06）

- **修复**：MQL5 新增 `FrozenGateReject()` 并置于 `HandleCommand` 最早入口
  （先于 items 初始化、先于所有命令分支），条件 `g_walCorrupt || g_state=="FROZEN"`，
  只回 ACK_FENCE_REJECT（fail-closed 不静默超时），绝不写 WAL / 不重置状态 / 不删 TMP；
  `CMD_REVOKE` 在该门禁下不可达。SimEA 同步把 frozen 门禁提到 EMERGENCY 之前。
  门禁**不含** `g_recoveryUnknown`（正常下单后会置 true，纳入会破坏正常多批次）。
- **验证**：新增 `test_f3_frozen_gate.py` 13 项（A~G 全覆盖：正常放行 / FROZEN 拒绝 /
  WAL 逐字节不变 / batch_id 不变 / 状态仍 FROZEN / 重启仍冻结 / 多命令不可绕过）；
  全量 pytest 主目录 206 + 交付子目录 38 = 244 PASS；静态校验 114/114 PASS。
- **编译**：MetaEditor v2.42，0 error / 0 warning，ex5 51046B（21:06:47）。
  v2.41 ex5 已备份到 `Experts/_v241_backup_20261212/`；新 ex5 与 Experts 源码哈希一致。
  **新 ex5 已部署，但尚未在真机重载**（待用户挂机确认后再跑场景 B 复验 + 场景 C）。
- **详见**：`F3_第七轮整改报告.md`、`test_f3_frozen_gate.py`、`f3_link_ea_check.py`（N 组铁律）。

---

## 场景 C~I

（待执行，逐场景增量填入）
