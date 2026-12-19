# F3 联调结果 — 请 GPT 独立复核

> 日期：2026-12-12
> 发送方：本地实现方
> 接收方：GPT（请独立判断，不要默认接受下面的自评）
> 状态：本地 perf 分支已提交、未 push、未合并 main、未部署、未替换正式主链路。

---

## 0. 请先读这一段（背景与边界）

我们在推进一个"几十单全平 ≤2 秒"的独立课题，全部在独立目录 `f1_batch_close/` 进行，
**快车道 v1（EA→共享内存→relay→bridge→copy_engine）一行未动**。
此前已完成 F0 冻结协议、F1 三阶段交接、F2 共享内存通道、F3 EA 原型（checksum 实机一致）、
F4 对账恢复、F5 从端实机性能（50 单 13ms）。本轮是 F3 联调：把前面各阶段的孤立能力
在跨进程条件下串成一条链。

**F0 冻结协议的关键安全模型**（请以此为准绳判断下面的偏离）：
- 三阶段交接：`PREPARE → OWNERSHIP_COMMITTED → EXECUTE_GRANTED`
- 提交链：`SUBMIT_INTENT → CALL_AUTHORIZED → SUBMITTED`
- 围栏：`emergency_epoch` 原子递增；`BEGIN IMMEDIATE` 串行竞争；旧 GRANT 不复活
- 下单前的最终门禁（原设计）：`grant.emergency_epoch == terminal.emergency_epoch AND emergency_state == NORMAL AND grant_state == EXECUTE_GRANTED AND ownership_matches == true`
- P0-A1：`client_intent_id` 必须由 EA 生成；`terminal_request_id` 只能取 `MqlTradeResult.request_id`

---

## 1. 我做了什么（联调链路）

```
controller/worker(Python, DB 权威)
   │ 共享内存 CMD (Global\XCATCross_BatchCmd_v1) + SetEvent
   ▼
执行 EA(MQL5, 从端)  ← 收到 CALL_AUTHORIZED 才 OrderSendAsync
   │ 共享内存 ACK (Global\XCATCross_BatchAck_v1)
   ▼
worker(F1 DB 两步事务 + F4 六维归因) → DB
```

worker 状态机（`f3_link.py`）：
```
prepare(DB 仲裁)
 → execute_batch → ACK_PERSISTED（EA 在每条 item 上报 client_intent_id）
 → commit_and_grant → ACK_GRANTED
 → two_step_authorize: submit_intent + emergency_check_before_submit
                       + mark_call_attempted + assert_call_authorized（全 DB 条件事务）
 → authorize_and_get_result: 下发 CMD_CALL_AUTHORIZED → EA OrderSendAsync → ACK_RESULT
 → reconcile（复用 F4）
```

---

## 2. 需要你独立判断的三个问题（核心）

### 【问题 1｜高优先级】intent/授权两步的通道与主导方改变，安全语义是否仍等价？

**F0 原设计**（§7.1 时序图）：EA 主动经 app.ipc 命名管道向 worker 发
`SUBMIT_INTENT_REQ` / `MARK_CALL_ATTEMPTED_REQ`，**在 EA 下单的临界点**由 worker 做 DB 事务校验。

**客观约束**：MQL5 EA 无法讲 Python 的 `multiprocessing.connection` AF_PIPE + authkey
协议（`app/ipc/transport.py`）。真机上 EA↔worker 唯一通道是 F2 共享内存，且 CMD 区单写者=worker，
EA 不能在 CMD 区发请求。

**联调采用 worker 主导的等价实现**：

| F0 逻辑步骤 | 联调落地 |
|---|---|
| EA 生成 client_intent_id | EA 在 ACK_PERSISTED 每条 item 上报（P0-A1 保留） |
| EA→worker SUBMIT_INTENT_REQ | worker 从 ACK 取 client_intent_id，直接调 `submit_intent()` |
| worker DB 登记 intent | `f1_db.create_submit_intent`（NORMAL/epoch/六元/grant_state 校验不变） |
| EA→worker MARK_CALL_ATTEMPTED_REQ | worker 调 `mark_call_attempted()` |
| worker 条件更新 call_attempted 0→1 | `f1_db.mark_intent_call_attempted`（BEGIN IMMEDIATE 串行竞争不变） |
| worker→EA CALL_ATTEMPT_GRANTED | worker 下发新命令 `command_type=7 CALL_AUTHORIZED`（共享内存） |
| EA OrderSendAsync | EA 收到 CALL_AUTHORIZED 才下单 |

**请你判断**：
1. 把 `mark_call_attempted` 从"EA 下单前主动请求"改成"worker 下发授权前完成"，
   `client_intent_id` 仍由 EA 生成、两步 DB 条件事务一行不少——这是否仍然等价？
2. 有没有我漏掉的不变量被这次通道变更破坏？

---

### 【问题 2｜高优先级，我自己发现的疑点】授权命令下发后到 EA 实际下单之间，存在 fence 的 TOCTOU 窗口

这一条是我在复核代码时自己发现的，**不确定是否可接受，请重点判断**。

**代码事实（worker 侧 `f3_link.py`）**：
```
two_step_authorize():
    submit_intent(...)
    emergency_check_before_submit(...)   # 此刻校验 epoch
    mark_call_attempted(...)
    assert_call_authorized(...)
# 两步全部完成后，authorize_and_get_result() 才下发 CMD_CALL_AUTHORIZED
```

**代码事实（EA 侧 `XCAT_F3_LinkExecutor.mq5` 的 CALL_AUTHORIZED 分支）**：
```
if(g_state == "FROZEN" || g_grantSeq == 0) → 拒绝下单
// 代码注释原文："检查紧急代次仍与签发时一致（简化：EA 侧未主动推送新 fence 时沿用；
//               真机强校验由 worker 的 submit_intent/mark_call_attempted DB 事务保证）"
// 逐单 OrderSendAsync
```
也就是说：**EA 侧并不校验"当前 epoch 是否仍等于 grant 签发时的 epoch"**，
它只在 `g_state != FROZEN` 且 `g_grantSeq != 0` 时下单。

**我推演的竞态时序**：
```
t1  worker 完成两步 DB 授权（此刻 epoch=E，正常），下发 CALL_AUTHORIZED (seq=N)
t2  EMERGENCY 触发：worker DB epoch→E+1，下发 CMD_EMERGENCY_NOTICE (seq=N+1)
t3  EA OnTimer(1s 轮询) 先读到 seq=N 的 CALL_AUTHORIZED（N > lastAppliedSeq）
     → g_state 仍为 GRANTED（seq=N+1 还没处理）→ EA 下单
t4  EA 读到 seq=N+1 EMERGENCY → 置 FROZEN，但单已进市场
```

**对比 F0 原设计**：EA 是在**下单临界点**主动发 `MARK_CALL_ATTEMPTED_REQ`，
worker 在那一刻的 DB 事务里校验 epoch；若 epoch 已升级则拒绝，EA 就不下单。
联调实现把 `mark_call_attempted` 提前到了"下发授权前"，EA 下单那一刻**不再有 DB 校验**，
因此这道紧贴下单时刻的防线被削弱了。

**请你判断**：
1. 这个 TOCTOU 窗口是否真实存在？还是被我看漏的某道机制覆盖了？
2. 如果真实存在，F0 冻结协议是否允许/已经考虑了这种异步下单窗口？
3. 修复方向哪个更符合 F0 精神：
   (a) EA 侧在下单前校验共享内存里的应急标志位（但 EMERGENCY 也是异步命令，仍有窗口）；
   (b) 让 EMERGENCY 走独立即时通道覆盖未执行的授权；
   (c) 其他（请给出方案）。

---

### 【问题 3｜中优先级】新增 `command_type=7 CALL_AUTHORIZED` 是否纳入冻结协议？

F0 冻结的枚举是 `1 EXECUTE_BATCH / 2 REVOKE / 3 GRANT / 4 QUERY / 5 EMERGENCY / 6 MARK_CALL_ATTEMPTED`。
联调新增 `7 CALL_AUTHORIZED`（worker 两步 DB 授权成功后下发，EA 收到才下单）。
我没有改 F0/F1 冻结的枚举定义文件，只在联调 EA 和 worker 里实现。

**请你判断**：这个新命令是
(1) 应正式纳入 F0 冻结协议（那样就要更新冻结文档并重新冻结），
还是 (2) 作为实现层细节保留、不进冻结文档？

---

## 3. 本地验证证据（供参考，不构成正确性的证明）

- **真实跨进程共享内存往返 PASS**：主进程 `WindowsBackend` 创建全局映射，独立子进程
  `f3_link_ea_sim.py` 打开同名映射。ACK 序列 `[2,3,4]`，`terminal_request_id=[9000001,9000002]`
  跨进程回传并落库。补上了 F2 报告里"WindowsBackend 未做真实跨进程收发"的缺口。
- **7 项 pytest 全过**（`test_f3_link.py`）：全链路对账 RECONCILED / 未授权不下单 / EMERGENCY 拒绝两步 /
  一次性授权二次必拒 / 急停旧 GRANT 不复活 / 旧 seq 拒绝 / 多 ticket 独立 intent。
- **35 项 MQL5 EA 静态安全校验全过**（`f3_link_ea_check.py`）：下单只在 CALL_AUTHORIZED 分支、
  `terminal_request_id` 只取 `MqlTradeResult.request_id`、测试 magic 隔离、
  `InpDryRun=true` 默认、围栏冻结、不碰快车道 v1。
- 命令幂等：`HandleCommand` 开头统一检查 `command_seq <= g_lastAppliedSeq` 跳过，
  CALL_AUTHORIZED 分支同样受此保护。

**注意**：以上全部是本地/跨进程模拟层证据，**真机 MQL5 EA 尚未挂机实跑**，
我没有宣称真机 PASS。

---

## 4. 我的自评（请独立验证，不要采信）

我认为问题 1 的等价实现在不考虑问题 2 的前提下是安全的：DB 仍是唯一权威，
EA 仍生成 intent，两步条件事务一行不少，未授权绝不下单。
但**问题 2 的 TOCTOU 窗口是真实的语义削弱**，我不确定它是否被 F0 原有机制覆盖，
这是我最需要你判断的一点。

---

## 5. 请你给出结论（逐条回复即可）

1. 问题 1：等价实现【通过 / 不通过】，理由，以及被破坏的不变量（如有）。
2. 问题 2：TOCTOU 窗口【真实存在 / 不成立】，若真实，推荐修复方案 a/b/c/其他。
3. 问题 3：command_type=7【纳入冻结协议 / 仅实现层保留】。
4. 其他你发现但我没列到的问题。

> 附：`F3_联调测试报告.md` 是本轮完整测试报告；`XCAT_F3_LinkExecutor.mq5` 是待挂真机的执行 EA；
> `f3_link.py` 是 worker 状态机源码。如需我提供具体代码行，我可以补充。
