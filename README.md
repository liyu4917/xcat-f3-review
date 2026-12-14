# F3 签发端 · 终审修订（第五轮）· 明文源码

供 GPT 用固定 commit SHA 逐文件读取（无需解压 ZIP）。
SHA256 见 交付/文件哈希清单.json；manifest 自身 SHA 39fc1fb5…

本轮修订（仅 GPT 终审 3 项）：
- P1: test_f3_pg_integration.py 实例级隔离（端点 fail-closed + 临时 owner，不碰共享 f3_audit_owner）
- P2: 应用账号间接权限（has_table_privilege 含继承 + 递归成员检查）
- P2: worker_id / fault_event_id 首尾空白拒绝（路由+服务层+审计）

关键文件：cloud/test_f3_pg_integration.py, cloud/app/routers/f3_credential.py,
cloud/app/services/f3_credential.py, 交付/逐项diff_四轮最终到终审修订_20261214.txt
