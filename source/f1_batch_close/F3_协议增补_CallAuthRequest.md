# F3 协议增补 · CALL_AUTH_REQUEST（按 GPT 独立复核方案 C）

> 日期：2026-12-12
> 状态：整改基线（GPT 复核后）。对应 F0 v1.3 §5.4 / §7.1 / §6.3 / §6.4。
> 不改动快车道 v1；F0/F1/F2 冻结文档的既有字段与取值保持不变，本文件只**新增**消息与时序约束。

---

## 1. 整改动机（GPT 复核结论，逐条对应）

GPT 复核判定 F3 联调"安全验收暂不通过"，三点结论：

1. **问题1 worker 主导两步授权：不通过（非严格等价）**。核心差异是"谁决定调用授权事务开始的时机"：
   原设计由 EA 在即将调用交易接口时触发，worker 事务是对 EA 此刻请求的最终裁决；
   联调实现却由 worker 提前主动消耗调用权（EA 可能还没到临界点就 `call_attempted=1`）。
2. **问题2 TOCTOU：真实存在，P1 必须修复**。worker 提前授权扩大了 F0 原本接受的"在途窗口"。
3. **问题3 command_type=7：正式纳入冻结协议**；修复方向选**方案 C**：恢复
   "EA 请求 → worker 裁决 → EA 执行"三段式，但用共享内存实现，不依赖命名管道。

本增补即方案 C 的落地定义。

---

## 2. 通道归属（严格遵循 F0 单写者约束，零新增共享内存区）

| 对象 | 单写者 | 承载 |
|---|---|---|
| `Global\XCATCross_BatchCmd_v1` | worker | worker→EA 命令（含 CALL_AUTHORIZED / CALL_AUTH_REJECTED） |
| `Global\XCATCross_BatchAck_v1` | EA | EA→worker 结果 **与请求**（新增 CALL_AUTH_REQUEST） |
| `Global\XCATCross_BatchEvent_v1` | 双方 SetEvent | 唤醒 |

关键点：EA→worker 的请求**复用 ACK 区**（EA 本就是 ACK 区单写者），不违反任何单写者规则，
也不需要让 MQL5 实现 Python 的 AF_PIPE+authkey。worker→EA 的授权仍走 CMD 区（worker 单写者）。

---

## 3. 新增消息定义

### 3.1 `ack_type=11 CALL_AUTH_REQUEST`（EA→worker）

EA 在**即将调用交易接口的临界点**写入；携带：

| 字段 | 来源 | 说明 |
|---|---|---|
| `batch_id` | EA 本地持久化 | 与 GRANT 同批次 |
| `position_ticket` / `position_identifier` | EA 本地 | 双层持仓标识 |
| `client_intent_id` | EA 生成并持久化 | P0-A1，EXECUTE_BATCH 时生成 |
| `grant_seq` | EA 持久化的 GRANT | 签发时值 |
| `lease_version` | EA 持久化的 GRANT | 签发时值 |
| `emergency_epoch` | EA 持久化的 GRANT | 签发时围栏代次 |

EA 在写请求前先本地核验：ticket 仍有效、intent 已持久化、本地状态为 GRANTED（非 FROZEN）。
`submit_intent_state` 在请求里填 `SUBMIT_INTENT_GRANTED`（表示意图已登记，**不等于**可下单）。

### 3.2 `command_type=7 CALL_AUTHORIZED`（worker→EA，正式纳入冻结）

**前置条件（唯一）**：worker 已在 `BEGIN IMMEDIATE` 事务中完成最终调用授权
（`mark_intent_call_attempted` 成功提交，`call_attempted 0→1`）。未提交绝不发送。

**绑定字段**：`batch_id`、`position_ticket`、`position_identifier`、`client_intent_id`、
`lease_version`、`grant_seq`、`emergency_epoch`、`command_seq`。

**语义**：只授权**一次** `OrderSendAsync` 调用，不代表券商已收到请求。

### 3.3 `command_type=8 CALL_AUTH_REJECTED`（worker→EA，实现层新增）

DB 裁决拒绝（fence 升级/epoch 不符/所有权不符/intent 状态不符/重复授权）时下发，
EA 收到后不下单、回 `ACK_FENCE_REJECT` 或 `ACK_RECEIVED`。便于真机观测拒绝原因。

### 3.4 `ack_type` 取值连续性

既有 `1..10` 不变；新增 `11 = CALL_AUTH_REQUEST`。冻结文档 §6.4 追加一行即可。

---

## 4. 修复后的完整时序（方案 C 三段式）

```
worker                                   EA(MQL5)                      DB
  |-- CMD EXECUTE_BATCH ------------------->|
  |<-- ACK_PERSISTED (client_intent_id) ----|   (EA 生成 intent, P0-A1)
  |                                         |
  |-- (DB) commit + issue_grant ------------------------------>   lease/grant/fence
  |-- CMD GRANT --------------------------->|
  |<-- ACK_GRANTED (fence_epoch_checked) ---|   (EA 持久化 GRANT, 仍禁下单)
  |                                         |
  |-- (DB) submit_intent 登记 -------------------------------->   intent, call_attempted=0
  |                                         |
  |                              [EA 到下单临界点]
  |                                         | 本地核验: ticket 有效/intent 在/GRANT 匹配/非 FROZEN
  |<-- ACK_CALL_AUTH_REQUEST (11) ----------|   携带 batch/ticket/cid/grant_seq/lease/epoch
  |                                         |
  |-- (DB) BEGIN IMMEDIATE 最终裁决 ------->|
  |    _verify_grant / fence NORMAL / epoch==grant.epoch
  |    六元所有权 / intent 状态 / call_attempted 0->1 (条件更新)
  |    ↑ 与 EMERGENCY 同一把锁竞争, 先提交者赢
  |                                         |
  |-- CMD CALL_AUTHORIZED(7) -------------->|   仅当 DB 提交成功; 否则 CALL_AUTH_REJECTED(8)
  |                                         | EA 逐条核验授权与本地 intent/GRANT/ticket/epoch 全匹配
  |                                         | -> OrderSendAsync 一次 (最多一次)
  |<-- ACK_RESULT (terminal_request_id) ----|   tri 取自 MqlTradeResult.request_id
  |-- (DB) record_terminal_result + F4 对账 ------------------->
```

**关键改变**：`mark_call_attempted`（调用权消耗）从 worker 主动阶段，移到
**收到 EA 的 CALL_AUTH_REQUEST 之后**才执行。这样 EMERGENCY 能在 EA 真正到临界点请求之前获胜，
恢复 F0 原设计的竞争语义。

---

## 5. 边界与在途规则（照 GPT 明确要求）

1. **授权事务先于 EMERGENCY 提交**：该调用权已消耗，属 F0 承认的"在途请求"
   （物理 API 可能晚于急停），**只核对、不重发、不生成第二个 intent**。绝不宣称急停能 100% 撤销已提交授权。
2. **worker 已提交但 CMD 未送达 / EA 未确认（崩溃）**：进入 `UNKNOWN / IN_FLIGHT_RECONCILING`，
   恢复后只对账，**禁止重新授权同一 intent**（复用 `recover_after_call_attempt`）。
3. **重复/旧消息**：`command_seq <= g_lastAppliedSeq` 丢弃旧命令；同一 intent 重复收到授权只允许一次调用；
   旧 epoch / 旧 grant_seq / 旧 intent 全部拒绝。
4. **命令覆盖风险**：`command_seq <= g_lastAppliedSeq` 只能识别旧消息，**不能证明新消息已送达或未被覆盖**。
   CMD 区采用"写命令→等 ACK 确认→再写下一条"的请求-确认节奏，避免连续写覆盖；
   EMERGENCY 作为高优先级可在任意时刻写入，EA 侧以 `command_seq` 最大者为准处理。

---

## 6. 需追加的定向测试（GPT 列明 7 项）

1. EA 请求前 EMERGENCY 先提交 → 拒绝授权，EA 不下单。
2. EA 请求后 EMERGENCY 与授权事务并发 → 先提交者赢。
3. 授权提交后、CMD 写入前 EMERGENCY → 按在途请求处理，不重复授权。
4. CMD 写入后、EA 读取前 EMERGENCY → 消息不被静默覆盖（command_seq 裁决）。
5. EA 收到授权后、调用前崩溃 → UNKNOWN，不自动重发。
6. 旧授权/旧 epoch/旧 intent/旧 grant_seq → 全部拒绝。
7. 同一 intent 重复收到授权 → 只允许一次调用。

---

## 7. 冻结动作

- F0 §6.3 追加 `7=CALL_AUTHORIZED`、`8=CALL_AUTH_REJECTED`（方向、前置、绑定字段见 §3）。
- F0 §6.4 追加 `11=CALL_AUTH_REQUEST`（方向 EA→worker）。
- F0 §7.1 时序图按本文件 §4 更新；§5.4 单事务重授权不变。
- 版本记录 + 针对性重新冻结；**不重写 F0 全文，不动 F1/F2，不动快车道 v1**。

---

## 8. GPT 最终整改增补（方案 C · 二轮复核，2026-12-12）

> 对应 GPT《F3 方案 C 最终整改任务书》。不推翻 §1–§7，只补齐批次原子性、逐票绑定、
> EA 本地持久化与命令可靠性。以下各条均为正式协议约束。

### 8.1 P0-1 批次授权单一原子事务

- 调用权消耗**不再逐 ticket 分别提交**，改为一个 `BEGIN IMMEDIATE` 覆盖整批：
  1. 验证批次数与冻结快照一致；
  2. 逐张校验 lease 六元（position_identifier/batch/lease_version/max_grant_seq/owner_state）、
     GRANT 状态、fence=`NORMAL`+epoch、intent_state=`COMMITTED`、call_attempted=0；
  3. 全部通过后同事务逐张条件更新 `call_attempted 0→1`（`WHERE call_attempted=0`）；
  4. `rowcount` 总和必须等于批次数，否则抛异常；
  5. 全部成功才提交；任一张失败 → **整批回滚，一张调用权也不消耗**。
- **EMERGENCY 与本事务争用同一把 DB 写锁**（单写者串行化），先提交者赢：
  - EMERGENCY 先提交 → 整批在 fence 校验处拒绝，全部回滚；
  - 批次授权先提交 → 整批成为在途，只核对、不重发、不生成第二个 intent。
- DB 接口：`Repo.mark_intents_call_attempted_batch(batch_id, terminal_id, items, hook=None)`。
  `hook` 仅供测试在第 N 张更新前注入 EMERGENCY 验证整批回滚，生产不传。

### 8.2 P0-2 EA intent 本地持久化（WAL）

- EA 在 `EXECUTE_BATCH` 生成每张 ticket 的 `client_intent_id` 后，立即写入本地 WAL 文件
  `xcat_f3_intent_wal.csv` 并 `FileFlush` 落盘。每行字段：
  `batch|ticket|position_identifier|client_intent_id|lease_version|grant_seq|emergency_epoch|requested|authorized`。
- GRANT 逐票字段落定、CALL_AUTH_REQUEST 发出、CALL_AUTHORIZED 消费后，均更新 WAL 并落盘。
- **EA 重启先恢复原 intent**：按 WAL 原样恢复 `client_intent_id`，**绝不重新生成**。
- 若存在 `requested=1 且 authorized=0` 的在途票 → 状态 `UNKNOWN / IN_FLIGHT_RECONCILING`：
  **不重发 CALL_AUTH_REQUEST、不重新授权、不重复下单**；只接受 worker 对账或重下发。
- 恢复"是否可继续授权"的唯一条件：能证明原调用权未消耗；否则一律 fail-closed。

### 8.3 P0-3 逐 ticket 完整身份绑定

- **禁止** `position_identifier = position_ticket` 的联调简化。EA 保存并上报真实
  `position_identifier`（live 时取 `POSITION_IDENTIFIER`，与 `InpMagic` 隔离校验并用）。
- `XCBatchTicket` 在 F0 §6.3 既有字段之后追加 4 个 F3 增补字段（双端 pack=1 对齐）：
  `f3_grant_seq` / `f3_lease_version` / `f3_emergency_epoch` / `f3_client_intent_id[36]`。
  GRANT 与 CALL_AUTHORIZED 逐票携带各自真值。**不得假定整批 grant_seq/lease_version/emergency_epoch 相同。**
- 请求帧（ACK 11，复用 `XCAckItem`）逐票携带真实 identifier/grant_seq/lease_version/
  emergency_epoch/client_intent_id；worker 逐票与 DB 核对，任一不符 → 整批拒绝。
- 授权帧（CMD 7）逐票携带 f3_* 字段；EA 逐票与本地 WAL 核对，**任何一张不匹配 → 整批拒绝执行**。
- header 中的 `grant_seq/emergency_epoch/lease_version` 仍为批次值（=max，兼容既有读端），
  但安全裁决以逐票 f3_* 为准。

### 8.4 P1-1 批次临界点预检

- 保留一次 `CALL_AUTH_REQUEST` 的批次语义（不改为逐单请求）。
- EA 发请求前对冻结快照**整批预检**：逐票确认持仓存在（非 dry-run）、magic=`InpMagic`、
  `POSITION_IDENTIFIER` 与本地 WAL 一致、intent 完整、已随 GRANT 落定；
  **全部通过才发一次请求**，任一失败整批不发（fail-closed）。
- 预检函数在真机 MQL5 EA 为 `PreflightBatch()`，在模拟器为 `SimEA.preflight_batch()`。

### 8.5 P1-2 拒绝消息与状态闭环

- DB 校验/裁决失败（fence 不符、六元不符、intent 状态不符、重复授权、字段不匹配）
  → worker **明确下发 `CMD 8 CALL_AUTH_REJECTED`**，不留 EA 空等。
- EA 收到 CMD 8 → 冻结本批、不下单、**不自行重试**。
- 批次事务失败后：若确认所有 ticket 均未消耗调用权，可重新进入授权流程；
  若已有调用权消耗记录（在途）→ 进入 UNKNOWN，禁止重试。

### 8.6 P1-3 命令可靠性边界（维持 §5 不变并明确）

- CMD/ACK 单请求、单响应，`generation` 与 `command_seq`/`result_seq` 单调；
  读端双读防撕裂 + checksum；旧序号帧丢弃。
- `command_seq` / `result_seq` 跨进程重启按时间戳/共享内存现值接续，不归零重来
  （真机 dry-run 三处修复：`item 清零 / result_seq 恢复 / command_seq 时间戳起点`）。
- CMD 单槽 + "写→等 ACK→再写下一条" 的请求-确认节奏；EMERGENCY 高优先级任意时刻可写，
  EA 以 command_seq 最大者裁决。序号只能识别旧消息，不能证明送达——
  故授权提交后 worker 崩溃按 UNKNOWN 处理，一律不重发。

### 8.7 验收映射（11 项）

见 `test_f3_acceptance.py`：acc1 批次原子回滚、acc2 急停竞争、acc3 逐票 grant_seq、
acc4 混合 lease、acc5 identifier≠ticket、acc6 EA 重启恢复、acc7 worker 崩溃 UNKNOWN、
acc8 拒绝送达、acc9 CMD 覆盖、acc10 重复授权、acc11 30 票完整执行。
四类证据（模拟 / 跨进程 / EA 编译 / MT5 真机）分别出证，互不替代。

---

## 9. 第三轮复核增补（WAL/UNKNOWN 恢复语义，v2.10）

> 依据：GPT 对 `0e4059c` 的第三轮源码复核（4 P0 + 6 P1）。本节并入协议增补，不推翻 F0/F1/F2。

### 9.1 P0-1 WAL 落盘顺序（不可倒置）

- EA 到达临界点：`PreflightBatch 全通过 → 置 requested=true → WAL 落盘成功 → 才发布 ACK 11`。
- **WAL 落盘失败：回滚 requested 内存标记、绝不发 ACK 11**（fail-closed），调用权不被 worker 裁决消耗。
- 所有 `WalPersistAll()` 调用必须检查返回值；失败按所在阶段处理：
  - 请求前/EXECUTE/GRANT：不回 ACK、不推进 command_seq；
  - 下单后：进入 UNKNOWN（真实结果不明，只走 F4 对账，绝不重发）。

### 9.2 P0-2 WAL 原子快照与损坏处理

- WAL 用 `临时文件写完整快照 → FileFlush → 回读完整性校验 → 原子替换正式文件`（FileMove）。
- 首行含 `WAL2|batch|state|expected_count|record_count|checksum`；数据行逐票带身份与 requested/authorized。
- 完整性校验：记录数 == 预期票数、无重复 ticket、字段合法（ticket>0、cid≥8）、checksum 匹配。
- 任何缺行 / 重复票 / 字段非法 / checksum 不符 → **整批 UNKNOWN/FROZEN，不跳过坏行继续执行**。

### 9.3 P0-3 急停语义（不得清除在途历史）

- EMERGENCY 只冻结**执行权限**（state=FROZEN、grant 失效），不得清 `requested[]`、不得清 UNKNOWN。
- 已消耗调用权的票据保留在途身份直到 F4 对账；EA 重启不得因急停而误判为 GRANTED 重新开放请求入口。
- 违反 F0「已消耗调用权不得重新授权」。

### 9.4 P0-4 CMD7 的 UNKNOWN 硬门禁

- `g_recoveryUnknown=true` 或 WAL 损坏时，**任何 CALL_AUTHORIZED 都不得触发 OrderSendAsync**，
  即使旧授权帧字段全部匹配。UNKNOWN 只能走 F4 对账，不能靠重收旧命令恢复执行。

### 9.5 P0-5 重启状态精确恢复

- OnInit 按 WAL 快照 `state` 与逐票 requested/authorized 精确恢复：
  - FROZEN / REJECTED / SUBMITTED / 在途未决 → UNKNOWN（禁请求、禁重下单）；
  - PREPARED / GRANTED 且无在途 → 对应状态，等待 worker 重下发；
  - 快照损坏 → FROZEN + UNKNOWN。
- **不得无条件把有 WAL 的批次恢复为 GRANTED**。

### 9.6 P1 补充

- **P1-1 拒绝冻结**：CMD 8 → FROZEN + WAL 持久化 REJECTED，EA 不自行重试（协议 §8.5）。
- **P1-2 集合校验**：CMD 7 执行前验证 `count == 本地票数`、ticket 唯一、集合与 WAL 一一对应；缺/重/多票整批拒绝。
- **P1-3 事务口径**：最终授权条件全部在批次原子事务内完成；事务提交成功即权威（调用权已消耗），
  不再做提交后的 `assert_call_authorized` 二次查询——避免"提交后失败却按回滚处理"的状态矛盾。
- **P1-4 执行前复检**：每笔 `OrderSendAsync` 前再次确认 ticket 存在、magic 正确、
  `POSITION_IDENTIFIER == WAL 持久化值`；不一致拒绝该票并进对账。
- **P1-5 意图 ID**：`client_intent_id` 改为不可预测 128-bit UUIDv4（MathRand 混合多源 + 变体位），
  不再用「时间+ticket」可预测格式。

### 9.7 第三轮验收映射（13 项 pytest + 4 真机场景）

见 `test_f3_gpt3.py`：P0-1 WAL 失败禁 ACK / ACK11 后崩溃 / P0-2 截断缺行重复坏 checksum /
P0-3 急停在途保留 / P0-4 UNKNOWN 零下单 / P0-5 精确恢复 / P1-1 拒绝冻结 / P1-2 集合三类 /
P1-3 事务口径源码断言 / P1-4+P1-5 源码断言 / 30 票文件 WAL 完整。
真机 MQL5 WAL 断电恢复四场景见 `f3_wal_restart_mt5.md`（**未执行，需用户挂机取证，不冒充通过**）。

---

## 10. 第四轮复核增补（原子替换 + 完整快照校验，v2.20）

> 依据：GPT 对公开仓库 `bb6f576` 的第四轮源码复核（2 P0 + 1 P1）。本节为协议最终增补，不推翻 F0/F1/F2 与前 9 节。

### 10.1 P0-1 WAL 真正原子替换（不得先删正式文件）

- **禁止** `FileDelete(WAL_FILE)` → `FileMove` 两步替换：两步之间存在"正式 WAL 已删、TMP 尚未改名"的崩溃窗口，
  EA 重启会误判为无未完成批次，丢失 intent 与在途记录。
- 改用 Windows 同卷原子换名：`MoveFileExW(WAL_TMP_abs, WAL_FILE_abs, MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH)`，
  内核一步完成，替换前/中/后崩溃最多留下"完整旧正式文件 + 完整 TMP"，不会有无文件窗口。
- FileOpen 用 `MQL5/Files/` 相对路径；MoveFileExW 用 `TERMINAL_DATA_PATH\MQL5\Files\` 绝对路径（Win32 需绝对路径）。
- 替换失败时**保留 TMP 不删**，供重启的崩溃窗口检测。
- **OnInit/WalRestore 同时检查 `WAL_FILE` 与 `WAL_TMP`**：
  - 正式缺失 + TMP 存在（替换前/中崩溃）、或 TMP 残留（替换失败）→ **整批 UNKNOWN/FROZEN，绝不当作"无 WAL"**；
    TMP 自身合法则载入其逐票身份供 F4 对账，但不允许重开请求入口或重下单。
  - 正式存在、无 TMP → 按 §9.5 精确恢复。

### 10.2 P0-2 WAL 完整快照整体校验

- **checksum 覆盖完整快照**：`FNV("WAL2|batch|state|expected|count|" + 全部逐票数据行)`，
  不再只覆盖逐票 body；首行 batch/state/expected/count 任一被改都会导致 checksum 不符。
- **state 白名单**：`WalStateValid()` 仅允许 `PREPARED/GRANTED/FROZEN/REJECTED/UNKNOWN/SUBMITTED`；
  非法 state 一律拒绝（防止首行 state 被改成任意值绕过校验）。
- 统一校验：batch_id 长度合法、每行 batch 与首行一致（防混批）、expected==declared==实际记录数、
  ticket 数值判重（防 `"01"/"1"` 绕过）、identifier>0、requested/authorized ∈ {0,1}、cid≥8。
- 任意头部/字段异常或 checksum 不符 → **整批 UNKNOWN/FROZEN，禁止恢复为 GRANTED**。

### 10.3 P1-1 Worker 拒绝路径闭环（不允许 EA 永久等待）

- `authorize_on_request()` 把**请求解析（items 存在性）、票数校验、重复/缺 ticket 校验、逐票字段校验、DB 批次事务**
  全部纳入统一 try/except。
- 可确认属于本批（`batch_id` 匹配）的任一校验失败 → 明确下发 `CALL_AUTH_REJECTED(8)`，EA 冻结不重试。
- 无法确认请求身份（`batch_id` 缺失/不匹配）→ worker 侧冻结 + 记录 `reject_reason`，绝不静默等待或自行重试，
  也不误伤其他批次的 CMD8。

### 10.4 第四轮验收映射（17 pytest + 源码铁律）

见 `test_f3_gpt4.py`：崩溃场景 1/2/3/4（正式删除前、TMP 写完替换前、替换后、正式缺失但 TMP 存在）/
state 篡改而 body 不变 / batch/expected/count 篡改 / 字段损坏与非法 state / Worker 三类畸形请求 CMD8 送达 /
所有异常零重新授权零下单 / MQL5 v2.20 原子替换与完整校验源码铁律。
真机 MQL5 原子替换四场景仍需单独执行（`f3_wal_restart_mt5.md` v2.20 更新），**SimEA 不代替真机**。

---

## 11. 第五轮增补（GPT 复核 c1e64e0，EA v2.30）

### 11.1 P1-1 Worker 异常入口全覆盖 + CMD8 写失败闭环

- `authorize_on_request()` 中 `req is None`、请求对象类型、`batch_id` 提取、身份识别（identifiable）、
  `items` 取值**全部在统一 try 异常域内**；请求非 dict、缺 batch_id、items 类型错/空、缺/重 ticket、
  逐票字段不符、DB 事务失败均有明确归宿，不允许"抛异常但 EA 永久等待"。
- 可确认本批（batch_id 匹配）→ 明确下发 `CMD 8 CALL_AUTH_REJECTED`。
- `CMD8` 的 `_cw.write()` 纳入异常捕获：写入失败设置 `cmd_write_failed`/`cmd_write_error`
  并触发 worker 冻结，不静默退出。

### 11.2 P1-2 worker 侧真实冻结硬门禁

- 冻结不再只是 `result.rejected=True`：新增 controller 级 `_worker_frozen` 硬状态 +
  `LinkResult.worker_frozen`/`worker_freeze_reason` 对外可观测字段。
- `_assert_worker_active()` 在 `authorize_on_request()` 与 `authorize_and_get_result()` 授权入口首行调用；
  冻结后任何继续裁决/下发授权一律 fail-closed（抛 `LinkError`），禁止后续继续处理。
- 无法确认请求身份的异常调用 `_freeze_worker()` 落实上述真实冻结。

### 11.3 P1-3 MQL5 WAL 数字字段严格解析

- 新增 `WalParseUInt`（逐字节 `0..9`、拒空/前导零/溢出）、`WalParseInt`（checksum 可负、模 2^64 覆盖 long min）、
  `WalParseSmall`（小范围整数拒超范围）；`WalValidateFile` 全部数字字段改用严格解析，
  不再用 `StringToInteger("1x")==1` 的宽松转换。
- WAL checksum 头部用**原始字段文本** `hf[1..4]` 重组，非规范字段不可被重新格式化"洗白"后通过。
- 任一数字字段异常 → WAL 校验失败 → `WalRestore()` 整批 UNKNOWN/FROZEN，禁止恢复 GRANTED。

### 11.4 P2-1 SimEA 与 MQL5 WAL 格式同构

- SimEA 磁盘 WAL 改为整数 state（PREPARED=0/GRANTED=1/FROZEN=2/REJECTED=3/UNKNOWN=4/SUBMITTED=5）
  + FNV-1a 64 位 checksum（十进制，可为负）+ latin-1 单字节编码 + 严格数字解析，
  与 MQL5 v2.30 `WalPersistAll`/`WalValidateFile` 逐字节同构。
- 目的：让 SimEA 文件测试真正映射 MQL5 解析/恢复行为，减少"Python 通过但 MQL5 不通过"的格式差异。
  但 **SimEA 仍不能代替真机 MQL5 实测**。

### 11.5 第五轮验收映射（32 pytest + 97 静态）

见 `test_f3_gpt5.py`：8 种 Worker 异常入口（CMD8/真实冻结、零 CMD7、零重授权、零下单）/
冻结硬门禁重复调用全拒 / CMD8 写失败故障状态 / 17 种 WAL 畸形数字字段 /
合法规范字段仍接受 / SimEA 整数 state+FNV checksum 同构实测 + FNV 参考实现比对。
MQL5 严格解析以 `f3_link_ea_check.py` L 组源码断言覆盖。
真机 MT5 WAL 八场景 A~H、Live 实单仍 **未执行**（见 `f3_wal_restart_mt5.md`、`F3_第五轮整改报告.md`）。

---

## 12. 第六轮增补（GPT 复核 4c41f57，EA v2.40）

### 12.1 WAL 异常行整批拒绝（最后一项源码修复）

- 删除 `WalValidateFile()` 中的 `if(StringLen(line) < 8) continue;`：短行不再被跳过。
- 新增独立 `WalValidateRecord(line, batch, f[])`：空行/短行/字段数≠9/非法数字/混批一律
  整批返回 false；每一条实际读取的数据行都必须完整合法，不允许跳过、修补或自动补齐。
- checksum 算法、头部原始文本重组、原子替换、WAL/TMP 崩溃窗口检测均不变（协议未改）。
- SimEA 新增同构 `_wal_validate_record()`，两端对异常行的拒绝规则完全一致。
- 测试 `test_f3_gpt5.py` 新增 W1~W10（含核心缺陷 W6：合法 WAL 末尾追加短垃圾行必须拒绝，
  重启进入 UNKNOWN_CORRUPT_WAL + FROZEN）。
- 真机 MT5 八场景 A~H 仍需独立实测，SimEA / pytest 不代替真机。
