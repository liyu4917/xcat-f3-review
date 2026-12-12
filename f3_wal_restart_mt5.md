# F3 v2.10 · 真实 MQL5 WAL 断电恢复测试步骤（需用户挂机执行）

> 依据：GPT 第三轮复核要求"真实 MQL5 EA 的 WAL 文件重启测试，不能只用 SimEA 内存镜像代替"。
> 状态：**未执行**。本文件是操作步骤，不是通过报告。执行后需把每一步实测输出贴回，才计入验收。
> 边界：dry-run 模式，不下真实订单（magic=47119999 测试仓占位票据）。

---

## 前置

- 从端 MT5（账号 40021868）已加载 **v2.10** ex5（`XCAT_F3_LinkExecutor.mq5`，版本号在图表 EA 属性确认）。
- `MQL5/Files/` 目录可写；测试前清空旧文件：`xcat_f3_intent_wal.csv`、`xcat_f3_intent_wal.tmp`、`xcat_f3_link_deals.csv`。
- 保留终端日志 `MQL5/logs/20261212.log` 便于取证。

---

## 场景 A：正常落盘 + 重启干净恢复（对应 P0-5）

1. 运行 `python f3_link_mt5.py`（dry-run，3 票），确认五步握手 PASS、`terminal_request_id=[0,0,0]`。
2. 打开 `MQL5/Files/xcat_f3_intent_wal.csv`，确认：
   - 首行格式 `WAL2|<batch>|<state>|<expected>|<count>|<checksum>`；
   - 数据行 3 行，逐票 `grant_seq` 为 1/2/3（各不相同）。
3. **重启 EA**：图表上删除 EA 再拖回（或禁用再启用），参数不变（InpDryRun=true, InpMagic=47119999）。
4. 查终端日志，应见：
   - `F3LINK Executor 启动 OK ... walRestored=3`；
   - 状态按快照恢复（无在途 → `state=GRANTED` 或 `SUBMITTED`，视快照状态而定）；
   - **不得**见 `WAL 损坏 → FROZEN`。
5. 判定：WAL 被正确解析、逐票身份恢复、未重新生成 cid。

---

## 场景 B：WAL 损坏 → 整批 UNKNOWN/FROZEN（对应 P0-2）

1. 先跑一次 dry-run 生成 WAL（同场景 A 步骤 1）。
2. **手动破坏 WAL**（任选一种）：
   - 删除最后一行（模拟截断/缺行）；
   - 复制某一行使 ticket 重复；
   - 改任意字符使 checksum 不符。
3. 重启 EA（删除重拖 / 禁用启用）。
4. 查终端日志，应见：
   - `F3LINK: WAL 快照损坏/不完整 → 整批 UNKNOWN/FROZEN（fail-closed, 不跳过坏行）`；
   - 启动行 `unknown=true`。
5. 再跑一次 `python f3_link_mt5.py`，确认 EA **零下单**（`terminal_request_id` 全 0），且不再响应旧授权。
6. 判定：损坏快照导致整批 UNKNOWN，未跳过坏行继续执行。

---

## 场景 C：ACK11 前 WAL 失败 → 不发 ACK（对应 P0-1）

1. 把 `MQL5/Files/` 临时设为只读（或用同名目录占位 `xcat_f3_intent_wal.tmp` 使写入失败）。
2. 跑 `python f3_link_mt5.py`，worker 在临界点步骤应超时/EARLY FAIL，EA 日志应见：
   - `F3LINK: CALL_AUTH_REQUEST 前 WAL 落盘失败, 拒绝发 ACK11（fail-closed）`。
3. 判定：WAL 失败时无 ACK11，调用权未被 worker 裁决消耗。

---

## 场景 D：在途 + 急停 + 重启 → 保留 UNKNOWN（对应 P0-3/P0-4）

1. 跑 dry-run 到临界点（EA 日志见 `发出 CALL_AUTH_REQUEST`），此时 interrupt：在运行 worker 前，向 CMD 区注入 EMERGENCY（用 `f3_link_crossproc.py` 的 emergency 步骤，或临时脚本写 CMD5）。
2. 查 EA 日志：`F3: EMERGENCY_NOTICE -> FROZEN（在途标记/UNKNOWN 保留, 只冻结执行）`。
3. 重启 EA，启动行应 `unknown=true`（因为快照含在途 requested=1）。
4. 手动写入一个旧 CMD7 授权帧（复用 `f3_link.py` 的 `authorize_and_get_result` 构造），确认 EA **零下单**，日志见：
   - `F3LINK: CMD7 被 UNKNOWN/WAL损坏 硬门禁拒绝, 零下单（只走F4对账）`。
5. 判定：急停未清在途，UNKNOWN 硬门禁挡住旧授权。

---

## 交付要求（执行后）

把以下四项证据贴回，才可宣称场景通过：
1. 每步的终端日志片段（`MQL5/logs/20261212.log` 对应时间段）。
2. WAL 文件内容（场景 A/B，注意不要包含任何私钥——本 WAL 只含 ticket/cid/身份/状态）。
3. `f3_link_mt5.py` 每次运行的控制台输出与 `f3_link_mt5_results.json`。
4. 场景 C/D 的 fail-closed 日志截图或文本。

**未执行前，以上四个场景一律记为"未测试"，不得写入报告称通过。**
