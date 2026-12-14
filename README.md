# F3 签发端 · 四轮最终修订 · 明文源码

供 GPT 逐文件读取（无需解压 ZIP）。SHA256 见 交付/文件哈希清单.json。

- 核心源码：cloud/app/services/f3_credential.py、cloud/app/routers/f3_credential.py、cloud/app/f3_credential_guard.py、cloud/app/f3_credential_models.py、cloud/app/config.py
- 迁移：cloud/alembic/versions/0005_f3_credential_issues.py
- 权限脚本：cloud/scripts/pg_f3_audit_privileges.sql、cloud/scripts/gen_f3_keypair.py
- 测试：cloud/test_f3_signing.py、test_f3_credential_api.py、test_f3_keygen.py、test_f3_migration.py、test_f3_pg_integration.py
- 交付文档：交付/ 目录（含逐项diff、测试原始输出、部署预案）
