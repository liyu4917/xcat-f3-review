# PR-1E 完整改代码源码交付：测试启动说明

## 1. 源码快照边界

本包按 `D:/Xcat/XCAT-Cross` 当前工作区实际源码复制，分支 `fix/fullclose-aggregation-20261214`，基准提交 `ef9d8d0`。

重要：`app/f3_executor_service.py` 在当前项目中不存在。F3 执行服务类 `F3ExecutorService` 位于 `app/f3_executor_daemon.py`，由 `app/workers/mt5_worker.py` 构造并启动；启动入口还包括 `app/main_app.py` 与 `app/workers/worker_main.py`。

本包只包含源码、测试、MQ5/MQL5 源文件、依赖清单与脱敏配置样例，不包含 `.ex5`、`.exe`、生产 WAL、freeze marker、租约文件、生产数据库或真实凭证。

## 2. 解压后安装依赖

完整 Windows 客户端运行环境：

```bash
python -m pip install -r requirements.txt
```

只做 F3 源码复核与单元测试，建议最小依赖：

```bash
python -m pip install -r requirements-test.txt
```

pytest 配置见 `pytest.ini`，已设置 `pythonpath = .`，不需要额外设置 `PYTHONPATH`。

## 3. 环境变量与配置样例

当前 F3 本地单测没有必填环境变量，也不需要 token、密码、私钥、订阅凭证或生产数据库地址。

`.env.example` 是脱敏说明模板；`directory.json.example`、`receiver.json.example`、`relay.json.example` 仅含占位符。不要把这些样例替换成生产凭证后再回传。

## 4. F3 相关测试命令

在解压后的 `source/` 目录执行：

```bash
python -m pytest tests/test_f3_daemon_reconcile.py tests/test_f3_pr1d_fault_injection.py tests/test_f3_pr1e_offset_atomic.py f1_batch_close/test_f1_handoff.py f1_batch_close/test_f2_shm.py f1_batch_close/test_f3_acceptance.py f1_batch_close/test_f3_disk_unwritable.py f1_batch_close/test_f3_freeze_marker.py f1_batch_close/test_f3_frozen_gate.py f1_batch_close/test_f3_gpt3.py f1_batch_close/test_f3_gpt4.py f1_batch_close/test_f3_gpt5.py f1_batch_close/test_f3_link.py f1_batch_close/test_f4_reconcile.py
```

单项重点测试：

```bash
python -m pytest tests/test_f3_pr1e_offset_atomic.py
python -m pytest tests/test_f3_pr1d_fault_injection.py
python -m pytest tests/test_f3_daemon_reconcile.py
```

原始测试输出见同目录 `测试原始输出.txt`。

## 5. 目录索引

- `app/controller.py`：F3 CLAIM 入口与健康门禁。
- `app/f3_executor_daemon.py`：`F3ExecutorService`、心跳、SUBMITTING 恢复、ACK 审计、INOUT 审计。
- `app/workers/mt5_worker.py`：worker 中 F3 服务构造与执行路径。
- `app/database/`：数据库、repository、schema 与迁移。
- `f1_batch_close/`：WAL、共享内存、EA 模拟器、MQ5 执行器与 F4 对账。
- `tests/`：PR-1D / PR-1E 故障注入、offset 原子消费、daemon 对账测试。
- `cross/`：relay / bridge 相关运行模块，便于完整复核调用链。
- `requirements.txt` / `requirements-test.txt`：完整运行与最小测试依赖。

## 6. 生产边界

本包未编译 MetaEditor 源码，未部署到生产，未触碰生产 WAL、冻结标记、租约、EXE 或 ex5。真机验收和 MetaEditor 编译仍需单独签字确认。
