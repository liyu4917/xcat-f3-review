# P1 · MASTER_FLAT 屏障 · 实现规格（2026-12-14）

## 设计铁律
1. **15 票并发执行主干冻结**：不改 OrderSendAsync、不改 WAL/fail-closed、不改 daemon 握手链。
2. **协议字段只增不减**：XCEvent struct 布局完全不变，只新增 event_type 常量。
3. **屏障失效 → 安全回退**：任何校验不通过都不提前封批，退回现有静默窗口机制（行为与今天完全一致）。
4. **开关默认关**：`master_flat_barrier_enabled=0`，只有显式开启才走屏障。

## 一、跨进程数据流（现状，不改）
```
VPS Sender EA --写--> 共享内存 XCEvent struct --> relay 读 struct
   --> _to_dict() 映射 event_type 数值->字符串 --> WSS envelope --> 本地 bridge
   --> validate_event() --> to_v18_event() --> controller._dispatch_event
   --> _send_action(close_full) --> claim_for_f3 聚合批次 --> daemon 轮询执行
```

## 二、MASTER_FLAT 事件编码（复用现有 struct 字段，零布局改动）
| struct 字段 | 全平事件用法 | MASTER_FLAT 屏障用法 |
|---|---|---|
| seq | 全局序号 | 全局序号（占一个 seq，丢失触发 gap→暂停，天然可靠）|
| event_type | 2 (XC_CLOSE) | **5 (XC_MASTER_FLAT)** |
| deal_ticket | deal ticket | `expected_count` = 本轮受管平仓数 |
| position_id | POSITION_IDENTIFIER | `flat_epoch` = 屏障轮次序号（Sender 自增）|
| volume | 平仓量 | 0 |
| symbol/source_id/created_at_ms | 原样 | source_id/created_at_ms 原样，symbol 空 |

数值 5 是新增，不覆盖 1/2/3/4。

## 三、各文件改动点

### 1. `cross/protocol.py`（本地 + VPS 均需同步）
- 加 `EV_MASTER_FLAT = "MASTER_FLAT"`，加入 `EVENT_TYPES`。
- `REQUIRED_BY_TYPE[EV_MASTER_FLAT] = ("event_key", "position_id")`。
- `to_v18_event` 保持不变（屏障不走 v18 事件路径）。

### 2. `cross/relay.py`（**VPS 端**）
- `type_map` 加 `5: EV_MASTER_FLAT`（一行）。
- 其余不动（envelope 透传、seq/gap 逻辑不变）。

### 3. `ea/XCATCrossSender.mq5`（**VPS 端，需重编译 ex5 + 重新挂载**）
- 加 `#define XC_MASTER_FLAT 5`。
- 维护 `g_flat_epoch`（屏障轮次，自增）、`g_flat_close_count`（本轮 CLOSE 计数）。
- 在 `DEAL_ENTRY_OUT/OUT_BY` 分支 `Publish(ev)` 后：
  - 若 `XC_CLOSE`（非 PARTIAL）：`g_flat_close_count++`。
  - 检查受管仓位是否归零：遍历 `PositionsTotal()`，按受管条件过滤（默认 magic = InpMagic 或直接全部，视 Sender 配置），统计 count。
  - 若 count==0 且 `g_flat_close_count>0`：发一条 XC_MASTER_FLAT：
    - `deal_ticket = g_flat_close_count`（expected_count）
    - `position_id = ++g_flat_epoch`
    - `source_id/created_at_ms` 原样
    - `Publish(flat)` 后 `g_flat_close_count=0`。
  - 防重复：同一轮只在归零瞬间发一次；count 归零前不发。
- **关键风险**：`OnTradeTransaction` 串行回调，`PositionsTotal()` 在最后一条 CLOSE 的 deal 回调时是否已归零需实测；若 MT5 在回调时仓位尚未从列表移除（时序差），屏障可能漏发 → 安全回退静默窗口，不会误封批（fail-safe）。

### 4. `cross/bridge.py`（本地）
- `EventSink` 加 `on_master_flat(v18ev)` 默认空实现。
- `ControllerSink.on_master_flat` → 调用 controller 新方法。
- `CrossReceiver._handle`：validate_event 后若 `ev["type"]==EV_MASTER_FLAT`，走 `on_master_flat`（仍经过 seq/gap/身份校验，不进 copy_engine）。
- 构造一个轻量 barrier dict：`{type, seq, expected_count, flat_epoch, source_id, master_login}` 传给 sink，不走 `to_v18_event`。

### 5. `app/controller.py`（本地）
- 加开关 `master_flat_barrier_enabled`（默认 0）。
- 加 `on_master_flat_barrier(barrier)` 方法：
  - 找当前终端的 `_fullclose_session`（含 batch_id / collected_count / seqs / last_ms）。
  - **有效性校验**（全部通过才提前封批）：
    1. 开关开启；
    2. 存在活动会话且 batch_id 未被 daemon 接管（`_batch_locked` 为 False）；
    3. barrier.expected_count == 会话已收集 CLOSE_FULL 票数 且 >0；
    4. barrier.seq 连续（bridge 已保证，二次核对会话 seqs 无缺口）；
    5. barrier 时间落在会话窗口内（last_ms ± 合理区间）。
  - 有效 → 写 DB 放行标记：`UPDATE batch_close_orders SET barrier_ready=1, barrier_at_ms=?, barrier_expected=? WHERE batch_id=? AND execution_owner='CLAIMED_BY_F3'`；写日志/activity。
  - 无效 → 写告警日志，**不写放行标记**（daemon 按静默窗口照常执行，行为=今天）。
- `_fullclose_session` 扩展字段：`collected_count`、`seqs`（用于核对）。
- 在 `_send_action` 聚合处每追加一票 `collected_count+=1; seqs.append(seq)`。

### 6. `app/f3_executor_daemon.py`（本地）
- 选批 SQL 从：
  `WHERE execution_owner=? AND COALESCE(updated_at_ms,created_at_ms)<=?`
  改为：
  `WHERE execution_owner=? AND (barrier_ready=1 OR COALESCE(updated_at_ms,created_at_ms)<=?)`
- `barrier_ready` 缺省 0（`ALTER TABLE ... ADD COLUMN barrier_ready INTEGER DEFAULT 0`），老库/未开屏障行为完全不变。
- **执行主干 run_once 一行不改**。

### 7. `app/database/migrations.py` + `schema.sql`（本地）
- V12：batch_close_orders 加 `barrier_ready INTEGER DEFAULT 0`、`barrier_at_ms INTEGER`、`barrier_expected INTEGER`。
- 幂等（PRAGMA 检查后再 ALTER）。

## 四、安全回退矩阵
| 场景 | 行为 |
|---|---|
| 开关=0 | 屏障事件被 bridge 丢弃/忽略，daemon 按静默窗口，=今天 |
| Sender 未发屏障 | 同上 |
| 屏障 seq 断档 | bridge gap→暂停；不封批 |
| expected_count 与收集数不符 | 不写 barrier_ready，daemon 走静默窗口 |
| 屏障早于 CLOSE 到齐 | expected_count>收集数，不封批；CLOSE 到齐后无第二道屏障 → 走静默窗口（安全） |
| barrier_ready=1 但批次已被 daemon 接管 | UPDATE 带 execution_owner 条件，不动非 CLAIMED 批次 |
| 老库无 barrier_ready 列 | V12 迁移幂等补齐；迁移失败 daemon SQL 报错→poll error 日志，不误执行 |

## 五、验收
- 离线单测：有效屏障→barrier_ready=1+daemon 选中；无效(数量不符/seq断档/开关关)→不选；老库兼容。
- 冻结回归：15 票既有测试全绿。
- 真机（需 VPS 部署后）：开关=0 复测一次确认无回归；开关=1 复测拿 T0-T9，对比基线 T1→T6=743ms 应降到 ~100ms 以内。

## 六、VPS 部署前置（需用户授权，不擅自执行）
1. `cross/protocol.py` + `cross/relay.py` 同步到 VPS relay 运行目录，重启 relay 服务。
2. `ea/XCATCrossSender.mq5` MetaEditor 编译 → ex5 部署到 VPS 终端 → 重新挂载 Sender EA。
3. 本地 V12 迁移 + controller/bridge/daemon 更新。
EOF
