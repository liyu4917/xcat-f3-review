"""F3 故障解除专用凭证 · 签发审计表（append-only，数据库层防篡改）

- f3_credential_issues：每次签发与拒绝都留痕，记录 admin_id/role/jti/kid/worker_id/
  fault_event_id/时间/IP，不保存 token 原文。
- jti 唯一索引（issued 时写），denied 时 jti 为 NULL（多 NULL 允许）。
- 数据库层 append-only：BEFORE UPDATE/DELETE/TRUNCATE 触发器，阻止普通 DML 篡改；
  PG 侧 ENABLE ALWAYS。**不声称能阻止表 owner / 超级用户**（他们可禁用触发器），
  防 DBA 需权限分离 + 外部/WORM 留存，见 scripts/pg_f3_audit_privileges.sql。
  DDL 定义见 app/f3_credential_guard.py，测试与迁移共用。
- 幂等：upgrade 检查表/索引是否已存在，避免误 downgrade 后重升失败。
- downgrade 保留表/数据/触发器（append-only 历史不可销毁）。

Revision ID: 0005
Revises: 0004
Create Date: 2026-12-14
"""
from alembic import op
import sqlalchemy as sa

revision = "0005"
down_revision = "0004"
branch_labels = None
depends_on = None

TABLE = "f3_credential_issues"


def upgrade():
    """幂等升级：表/索引已存在时补齐而非重建。"""
    bind = op.get_bind()
    insp = sa.inspect(bind)

    if not insp.has_table(TABLE):
        op.create_table(
            TABLE,
            sa.Column("id", sa.Uuid(), primary_key=True),
            sa.Column("outcome", sa.String(16), nullable=False),
            sa.Column("admin_id", sa.Uuid(), nullable=False),
            sa.Column("role", sa.String(16), nullable=False),
            sa.Column("worker_id", sa.String(128), nullable=True),
            sa.Column("fault_event_id", sa.String(128), nullable=True),
            sa.Column("jti", sa.String(64), nullable=True),
            sa.Column("kid", sa.String(64), nullable=True),
            sa.Column("issued_at_ms", sa.BigInteger(), nullable=True),
            sa.Column("expires_at_ms", sa.BigInteger(), nullable=True),
            sa.Column("deny_reason", sa.String(200), nullable=True),
            sa.Column("ip_address", sa.String(64), nullable=True),
            sa.Column("created_at", sa.DateTime(timezone=True), nullable=False,
                      server_default=sa.func.now()),
        )
        insp = sa.inspect(bind)

    existing = {ix.get("name") for ix in insp.get_indexes(TABLE)}
    if "idx_f3_cred_issues_admin" not in existing:
        op.create_index("idx_f3_cred_issues_admin", TABLE, ["admin_id", "created_at"])
    if "idx_f3_cred_issues_jti" not in existing:
        op.create_index("idx_f3_cred_issues_jti", TABLE, ["jti"], unique=True)

    # DDL 自身幂等（SQLite IF NOT EXISTS / PG DROP IF EXISTS + ENABLE ALWAYS）
    from app.f3_credential_guard import install_append_only_guards
    install_append_only_guards(bind)


def downgrade():
    """审计历史不可销毁：刻意不删表/触发器/数据。

    正常生产回滚只回退应用代码、路由与配置，DB 版本保持 0005（见部署预案）。
    若误执行 downgrade 0004，因 upgrade() 幂等，可再次 upgrade 0005 恢复版本号，
    表与历史数据全程保留。
    只有确认从未产生正式记录且经单独书面审批，才允许 DBA 手工物理清理。
    """
    pass
