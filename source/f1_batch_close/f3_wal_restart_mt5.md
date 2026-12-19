# F3 v2.40 · 真实 MQL5 WAL 断电恢复 / 原子替换测试步骤（需用户挂机执行）

> 依据：GPT 第三轮要求"真实 MQL5 EA 的 WAL 文件重启测试，不能只用 SimEA 代替" +
> 第四轮 P0-1 要求"原子替换前/中/后三种崩溃测试、正式缺失但 TMP 存在不得当无 WAL" +
> 第六轮 P2 要求"WAL 任何非法行（空行/短行/字段数≠9/非法数字）整批拒绝，不跳过坏行"。
> 状态：**未执行**。本文件是操作步骤，不是通过报告。执行后需把每一步实测输出贴回，才计入验收。
> 边界：dry-run 模式，不下真实订单（magic=47119999 测试仓占位票据）。
> 版本沿革：v2.20 WAL 改 `MoveFileExW` 真原子换名 + 完整快照 checksum；
> v2.30 数字字段严格解析 + 整数 state；v2.40 删除短行跳过、每条数据行走 `WalValidateRecord` 整批拒绝。
> **当前待验证版本 = v2.40**。

---

## 前置

- 从端 MT5（账号 40021868）图表上已加载 **v2.40** ex5：务必先在图表上**删除旧 EA 再拖回**（或禁用再启用），
  在 EA 属性/启动日志确认版本（`MQL5/Experts/XCAT_F3_LinkExecutor.ex5` 生成时间应为编译当日，
  日志启动行应见 `F3LINK Executor 启动 OK ...`）。仅替换 ex5 文件而不重载，图表仍跑旧版，**不算通过**。
- `WAL2` 首行格式（v2.30+ 为整数 state，非文字）：`WAL2|<batch>|<state:int>|<expected>|<count>|<checksum>`；
  state 编码 `0=PREPARED 1=GRANTED 2=FROZEN 3=REJECTED 4=UNKNOWN 5=SUBMITTED`。
- `MQL5/Files/` 目录可写；测试前清空旧文件：`xcat_f3_intent_wal.csv`、`xcat_f3_intent_wal.tmp`、
  `xcat_f3_link_deals.csv`（当前目录残留 v2.10 时代的文字表头旧 WAL，必须先清空，否则会被判损坏）。
- 保留终端日志 `MQL5/logs/20261212.log` 便于取证（UTF-16 编码，用支持 Unicode 的方式读取）。

---

## 场景 A：正常落盘 + 重启干净恢复（对应 P0-5）

1. 运行 `python f3_link_mt5.py`（dry-run，3 票），确认五步握手 PASS、`terminal_request_id=[0,0,0]`。
2. 打开 `MQL5/Files/xcat_f3_intent_wal.csv`，确认：
   - 首行格式 `WAL2|<batch>|<state:int>|<expected>|<count>|<checksum>`（v2.40 整数 state，如 `1`=GRANTED）；
   - 数据行 3 行，每行 9 字段 `batch|ticket|identifier|cid|lease|grant_seq|epoch|requested|authorized`，
     逐票 `grant_seq` 为 1/2/3（各不相同）。不应再有 v2.10 时代的文字表头 `batch|ticket|...`。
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
   - 改任意字符使 checksum 不符；
   - 在末尾追加一条短垃圾行 `x`（v2.40 第六轮核心修复：不得再被跳过）。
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

## 场景 E：替换前崩溃（正式 WAL 存在、TMP 已写完但未替换）→ 对应 P0-1

1. 先跑一次 dry-run 生成合法正式 WAL（同场景 A 步骤 1），把该文件另存为 `wal_good.csv` 备份。
2. 再跑第二次 dry-run 到临界点，在 EA 写完 `xcat_f3_intent_wal.tmp` 但尚未换名时**冻结/关闭终端**
   （可用把 `xcat_f3_intent_wal.csv` 设为只读制造 MoveFileExW 失败，使 TMP 保留）。
3. 确认 `MQL5/Files/` 下 **正式 WAL 仍在（旧快照）+ TMP 存在（新快照）**。
4. 重启 EA，日志应见：`F3LINK: WAL 检测到未完成替换（正式缺失或TMP残留）→ 整批 UNKNOWN/FROZEN（tmpOk=true）`；
   启动行 `unknown=true`。
5. 再跑一次 dry-run，确认 EA 零下单（旧 CMD7 被 UNKNOWN 硬门禁拒绝）。
6. 判定：替换失败残留 TMP 没有被当作正常快照放行。

## 场景 F：替换前崩溃（正式 WAL 被删、TMP 存在）→ 对应 P0-1

1. 跑 dry-run 生成合法 WAL，备份为 `wal_good.csv`。
2. 手动删除 `xcat_f3_intent_wal.csv`，保留同名 `.tmp`（可用备份改名为 `.tmp`）。
3. 重启 EA，日志应见 `未完成替换 → UNKNOWN/FROZEN（tmpOk=true）`，启动行 `unknown=true`。
4. **关键**：不得出现"无 WAL = 无未完成批次"的干净启动；不得重新生成 cid。
5. 判定：正式缺失但 TMP 存在时，没有被误判为无 WAL。

## 场景 G：替换后崩溃（正式 WAL 已是新快照、无 TMP）→ 对应 P0-1/P0-5

1. 正常跑 dry-run 使替换完成（`MoveFileExW` 成功后 TMP 自动消失）。
2. 确认目录下只有 `xcat_f3_intent_wal.csv`、无 `.tmp`。
3. 重启 EA，日志应见按快照精确恢复（`walRestored=票數`、`unknown=false` 或按在途状态 UNKNOWN），**不得**见 WAL 损坏。
4. 判定：原子替换完成后快照完整可读，精确恢复不重新授权。

## 场景 H：篡改 WAL 首行 state（逐票数据不变）→ 对应 P0-2

1. 跑 dry-run 生成合法 WAL，备份。
2. 用文本编辑器只把首行 `GRANTED` 改成 `SUBMITTED`（**不要改 checksum，不要改任何数据行**）。
3. 重启 EA，日志应见 `WAL 快照损坏/不完整 → 整批 UNKNOWN/FROZEN`；启动行 `unknown=true`。
4. 判定：checksum 覆盖首行，state 篡改被检出，没有恢复成 GRANTED 重开请求入口。

---

## 场景 I：异常行整批拒绝（v2.40 第六轮，对应 W1~W10）

1. 跑 dry-run 生成合法 WAL，备份为 `wal_good.csv`。
2. 分三次篡改（每次恢复备份后再改）：
   - **I-1 中间插入空行**：在第 2 行前插入一个空行；
   - **I-2 末尾追加短垃圾行**：文件末尾加一行 `x`（第六轮核心缺陷 W6——旧版会跳过并通过）；
   - **I-3 字段数错误**：任一数据行删掉一个字段（变 8 字段）或多加一个字段（变 10 字段）。
3. 每次重启 EA，日志均应见：
   - `F3LINK: WAL 快照损坏/不完整 → 整批 UNKNOWN/FROZEN（fail-closed, 不跳过坏行）`；
   - 启动行 `unknown=true`。
4. 三种篡改都不得出现 `walRestored=3` 或干净 GRANTED 恢复；再跑 dry-run 确认零下单。
5. 判定：v2.40 对空行/短行/字段数错误一律整批拒绝，坏行不被跳过（与 SimEA W1~W10 同构）。

---

## 交付要求（执行后）

把以下四项证据贴回，才可宣称场景通过：
1. 每步的终端日志片段（`MQL5/logs/20261212.log` 对应时间段）。
2. WAL 文件内容（场景 A/B，注意不要包含任何私钥——本 WAL 只含 ticket/cid/身份/状态）。
3. `f3_link_mt5.py` 每次运行的控制台输出与 `f3_link_mt5_results.json`。
4. 场景 C/D 的 fail-closed 日志截图或文本。
5. 场景 E/F/G/H 的原子替换崩溃窗口日志（含 `未完成替换 → UNKNOWN/FROZEN` 与 `tmpOk=true`）+ 对应 WAL/TMP 文件快照。
6. 场景 I-1/I-2/I-3 的异常行整批拒绝日志（含 `不跳过坏行`）+ 对应被篡改的 WAL 文件快照。

**未执行前，以上 A~I 九个场景（GPT 原定 A~H + v2.40 第六轮新增 I）一律记为"未测试"，
不得写入报告称通过。SimEA 测试不代替真机。**
