# PR-1F 源码整改交付说明

日期：2026-12-19  
基线：PR-1E 分支 `pr1e-full-source-20261219`（用户指定快照提交短 SHA `59b6182`）  
整改分支：`gpt/pr1e-remediation-20261219`

## 本轮实际修改

### 1. WAL 归档必须是同批 COMPLETED

修改：
- `f1_batch_close/XCAT_F3_LinkExecutor.mq5`
- `f1_batch_close/f3_link_ea_sim.py`

新增 MQL5 `WalArchiveIsCompletedForBatch()`：先通过完整 WAL checksum/记录校验，再核对归档头的 batch_id 和 state 必须为 `WAL_ST_COMPLETED`。旧归档即使格式与 checksum 合法，只要仍是 PREPARED/GRANTED/SUBMITTED，就不能被复用为完成归档，也不能落 done marker。
SimEA 同步执行同一状态限制，避免模拟器与真实 EA 行为不一致。

### 2. 冻结标记格式异常时 fail-closed

修改：
- `f1_batch_close/XCAT_F3_LinkExecutor.mq5`

OnInit 无法解析 freeze marker 的 batch_id 时，将其视为“不能证明与 done marker 同批”，不得被旧批次的完成标记清除。写 freeze marker 时优先使用 WAL batch，缺失时回退到当前 pending batch。

### 3. INOUT 反手必须冻结并人工核实

修改：
- `f1_batch_close/XCAT_F3_LinkExecutor.mq5`
- `app/f3_executor_daemon.py`

EA 的 INOUT 审计函数现在返回写入结果。发生 INOUT 后，无论审计写入是否成功，EA 都立即进入 FROZEN/UNKNOWN 并写独立 freeze marker；INOUT 不进入 OUT 成交量核销。
daemon 严格校验 INOUT 审计的 JSON、schema、kind、batch、deal、identifier、entry、volume。审计损坏/读取失败会将批次隔离为 UNKNOWN；发现本批 INOUT 同样隔离，不推进 offset、不释放租约、不发送 WAL COMPLETE。不能仅凭旧 position_ticket 消失推断原仓位生命周期已结束。

### 4. NDJSON 拒绝证据先持久化，再推进 offset

修改：
- `app/f3_executor_daemon.py`

新增 `persist_ndjson_rejections()`：
- 将解析拒绝与 F4 语义拒绝写入同目录 `xcat_f3_rejected_evidence.ndjson`；
- 记录 batch_id、terminal_id、拒绝详情和稳定 SHA-256 event_id；
- 重试前扫描 event_id，避免相同 offset 重读造成审计重复；
- append 后执行 flush + fsync；
- 审计文件已有损坏行、不可写或 fsync 失败时，保持旧 offset，不跳过拒绝证据。

原本 deal 入账异常时保持 offset 的规则继续保留；现在“永久拒收”也必须完成持久化审计，才能安全推进游标。

### 5. 诊断兜底文件 fsync

修改：
- `app/f3_executor_daemon.py`

DB 状态写入失败时，诊断 fallback JSONL 现在也执行 flush + fsync，降低进程/系统崩溃时丢失最后一道诊断记录的风险。

## 本轮新增/更新测试

文件：`tests/test_f3_pr1e_offset_atomic.py`

新增覆盖：
- 拒绝审计 fsync 与 event_id 幂等；
- 拒绝审计损坏时 fail-closed；
- 拒绝审计失败时 offset 不推进；
- 同批旧 PREPARED 归档不得提升为 COMPLETED；
- INOUT 反手触发 UNKNOWN 且 offset 保持；
- INOUT 审计损坏触发 UNKNOWN；
- MQL5 INOUT 分支必须冻结并写 freeze marker；
- MQL5 归档复用必须检查 COMPLETED 状态。

建议在完整源码目录运行：

```bash
python -m pytest tests/test_f3_pr1e_offset_atomic.py tests/test_f3_pr1d_fault_injection.py tests/test_f3_daemon_reconcile.py -q
python -m compileall -q app f1_batch_close tests cross main.py cross_main.py
```

## 验收边界与当前状态

- 本轮只写入独立整改分支；未改 PR-1E 原分支、main 或 V4.0 执行主线。
- 未部署线上服务；未触碰生产 WAL、freeze marker、租约、数据库或真实账户。
- 未编译 EX5；EA 编译和真机交易验收必须在隔离测试终端完成。
- 当前会话可通过 GitHub 源码接口读写文件，但没有可执行的本地源码工作区，也没有可触发的 GitHub Actions 工作流。因此**本轮新增测试尚未实际运行**；不能把 PR-1E 原提交中的 `260 passed` 作为本轮整改测试结果。
- 合入或部署前，必须先执行上面的 pytest 与 compileall；EA 还需 MetaEditor 编译，并完成 WAL 归档碰撞、损坏 freeze marker、INOUT、审计磁盘写失败等故障注入。
