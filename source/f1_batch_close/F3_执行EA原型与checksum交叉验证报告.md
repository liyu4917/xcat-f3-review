# F3 执行 EA 原型 + checksum 双端实机交叉验证报告

> 日期：2026-12-12
> 阶段：F3（MQL5 侧执行 EA 原型）
> 边界：**原型，不下单**；快车道 v1 映射与正式主链路一行未动；未合并 main、未部署、未打包。
> 提交：`1769d9f`（原型代码）+ 本报告（实机验证结果）

---

## 一、结论先行

**F3 原型完成，checksum 双端实机交叉验证 PASS（5/5 逐字节一致）。**

- MQL5 执行 EA 原型 `XCAT_BatchExecutor.mq5` 已编译（MetaEditor X64 Regular，**0 errors / 0 warnings**）。
- 挂到从端 MT5（MetaTrader 5-1，账号 40021868，build **6380**）OnInit 自检，生成真实 CSV。
- 5 项 checksum（3 标准向量 + 2 真实结构体快照）与 Python F2 冻结算法**逐字节一致**，证明双端收发命令/ACK 时不会产生 checksum 误判丢单。

这是 MQL5 终端**实机**输出，不是 Python 模拟。模拟层等价性此前已验证（标准向量 `a=AF63DC4C8601EC8C`），本次用真机输出做了最终确认。

---

## 二、MQL5 执行 EA 原型实现清单

文件：`f1_batch_close/XCAT_BatchExecutor.mq5`（492 行）

| 能力 | 实现 | 状态 |
|---|---|---|
| 打开三块专用对象 | `BatchCmd_v1` / `BatchAck_v1` / `BatchEvent_v1`（`OpenFileMappingW`） | ✅ |
| 读命令区 | 双读 generation + slot_state 防撕裂；checksum 校验（排除 slot_state[4B]/checksum[8B]） | ✅ |
| 写 ACK 区 | result_seq 单调；WRITING→payload+checksum→READY + `SetEvent` | ✅ |
| FNV-1a-64 checksum | `ulong` 环绕乘法（mod 2^64）+ 有符号转 long，与 Python `_to_i64` 对齐；offset 用 F1 实测值（cmd=72 / ack=40，不手算） | ✅ |
| 三阶段 EA 侧状态机 | `EXECUTE_BATCH → ACK_PERSISTED`（每 ticket 生成 client_intent_id）；`GRANT → ACK_GRANTED`（持久化签发时 emergency_epoch）；`EMERGENCY_NOTICE → FROZEN`（旧 GRANT 不复活） | ✅ |
| command_seq 去重 | `command_seq <= last_applied_seq` 旧命令拒绝（ACK_STALE_REJECT，§7.4） | ✅ |
| 自检模式 | `#ifdef XCAT_F3_SELFTEST`：OnInit 输出固定向量 + 真实结构体快照 checksum 到 CSV（`%I64d` 有符号十进制，规避 hex 格式歧义） | ✅ |

**原型边界（重要）**：
- **绝不调用 `OrderSendAsync`、不下单**。只有拿到 `CALL_ATTEMPT_GRANTED` 才允许下单，该链路留待后续联调。
- `SUBMIT_INTENT_REQ` / `MARK_CALL_ATTEMPTED_REQ` 走 `app.ipc` 管道（F0 §3.1），本原型**不连接**——EA 侧仅完成到 ACK_GRANTED 的状态推进。
- 不碰 v1 映射（`Global\XCATCross_*` 原快车道对象名未出现在 ACK/CMD 常量中，只用 `*_Batch*_v1`）。

---

## 三、checksum 双端实机交叉验证

### 3.1 验证方法

1. MQL5 EA 挂图表，`OnInit → SelfTest()` 计算 FNV-1a-64，写入 `MQL5/Files/xcat_f3_checksum_mql5.csv`。
2. Python 脚本 `f3_checksum_crosscheck.py` 用 F2 冻结的 `fnv1a64`（与 `f2_shm_channel.py` 同源）独立算期望值。
3. 逐项比对有符号 int64，任一不等即 FAIL（双端 checksum 不兼容 → EA 会丢命令/ACK）。

### 3.2 结果（MQL5 build 6380，实机 CSV）

| 向量 | Python F2 | MQL5 实机 | 判定 |
|---|---|---|---|
| `a` | AF63DC4C8601EC8C | AF63DC4C8601EC8C | ✅ |
| `abc` | E71FA2190541574B | E71FA2190541574B | ✅ |
| `empty` | CBF29CE484222325 | CBF29CE484222325 | ✅ |
| `XCBatchHeader`（真实快照，清空 slot/checksum 字段） | 3B56DA4FFDC7397C | 3B56DA4FFDC7397C | ✅ |
| `XCAckHeader`（真实快照，清空 slot/checksum 字段） | 3BBB4A69281508ED | 3BBB4A69281508ED | ✅ |

MQL5 CSV 的 META 行确认 checksum offset：`cmd_checksum_off=72`、`ack_checksum_off=40`，与 Python/F1 实测布局一致。

**判定：PASS —— 5 项 checksum 双端逐字节一致。**

### 3.3 过程中修复的一个 bug（解析脚本，非算法）

首轮比对 5 项全部"MQL5 缺失"，一度显示 FAIL。根因是 `f3_checksum_crosscheck.py` 的 `parse_mql5_csv()` 按 `utf-16` 优先解码——MQL5 `FILE_ANSI` 写出的这份 CSV 是**纯 ASCII、无 BOM**，utf-16 解码不报错但把字节两两组合成乱码，导致所有 `VEC,`/`STRUCT,` 行解析不到。

修复：仅当检测到 UTF-16 BOM（`FF FE` / `FE FF`）才用 utf-16，否则 utf-8（ASCII 是其子集）→ gbk 回退。修复后用同一份 CSV 复跑即 PASS。**这是读取端编码 bug，与 checksum 算法、MQL5 EA 无关**；EA 侧 `%I64d` 输出及算法均正确，无需改动。

---

## 四、证据文件

| 文件 | 说明 |
|---|---|
| `XCAT_BatchExecutor.mq5` | MQL5 执行 EA 原型（含自检宏） |
| `xcat_f3_checksum_mql5.csv` | MQL5 build 6380 实机自检原始输出（已归档） |
| `f3_checksum_crosscheck.py` | Python 侧期望值生成 + 双端比对（含编码 bug 修复） |
| `F3_执行EA原型与checksum交叉验证报告.md` | 本报告 |

复现命令：
```bash
cd D:/Xcat/XCAT-Cross/f1_batch_close
python f3_checksum_crosscheck.py --print-expected              # 仅看 Python 期望值
python f3_checksum_crosscheck.py --mql5 xcat_f3_checksum_mql5.csv   # 用归档实机CSV复验
```

---

## 五、边界与下一步

**已验证**：MQL5 EA 原型编译通过、checksum 双端实机一致、三阶段 EA 侧状态推进逻辑（源码级）、不下单声明。

**未验证（后续阶段）**：
- `SUBMIT_INTENT_REQ` / `MARK_CALL_ATTEMPTED_REQ` 经 `app.ipc` 管道的端到端联调（F0 §3.1）。
- 真实跨进程共享内存收发（MemoryBackend 是源码逻辑测试；本次自检只验 checksum 值，未验完整 CMD/ACK 往返读写）。
- Netting 反转、50 单性能（≤2 秒）、外部成交归因、MT5 Demo 实机全平（F0 §16 实机项）。
- 生产库 PostgreSQL 触发器等价写法（当前 SQLite `RAISE(ABORT)`，已在代码注释标注）。

**下一步**：F4（对账恢复）或进入 F3 联调（把 ipc 管道的 intent/授权两步接上）。F5（10/30/50 单，50 单 ≤2 秒硬指标）通过前不合并、不替换主链路、不部署客户。
