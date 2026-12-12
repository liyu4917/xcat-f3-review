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
