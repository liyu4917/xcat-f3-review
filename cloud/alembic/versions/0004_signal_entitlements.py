"""V0.6 第三刀：新增 signal_entitlements（用户×信号源订阅权益）

门禁核心表：
- 一个用户一个信号源一条权益（唯一约束 user_id + source_key）。
- 续费延长期限并更新 max_followers；退款/撤销置 status=revoked。
- source_key 为信号源账号登录号字符串，与 signal_deals 对齐，不建物理外键
  （线上 signal_sources 表由外部系统维护，结构不在本工程内）。
- status: active / expired / revoked
- grant_source: manual / payment / trial

全用通用 SQLAlchemy 类型，PostgreSQL / SQLite 均可建表（便于本地验证）。

Revision ID: 0004
Revises: 0003
Create Date: 2026-12-10
"""
from alembic import op
import sqlalchemy as sa

revision = "0004"
down_revision = "0003"
branch_labels = None
depends_on = None


def upgrade():
    op.create_table(
        "signal_entitlements",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("user_id", sa.Uuid(), nullable=False),
        sa.Column("source_key", sa.String(64), nullable=False),
        sa.Column("max_followers", sa.Integer(), nullable=False, server_default="1"),
        sa.Column("status", sa.String(16), nullable=False, server_default="active"),
        sa.Column("grant_source", sa.String(16), nullable=False, server_default="manual"),
        sa.Column("starts_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("source_order_id", sa.Uuid(), nullable=True),
        sa.Column("note", sa.String(200), nullable=True),
        sa.Column(
            "created_at", sa.DateTime(timezone=True), nullable=False,
            server_default=sa.func.now(),
        ),
        sa.Column(
            "updated_at", sa.DateTime(timezone=True), nullable=False,
            server_default=sa.func.now(),
        ),
        sa.ForeignKeyConstraint(["user_id"], ["users.id"]),
        sa.UniqueConstraint("user_id", "source_key", name="uq_entitlements_user_source"),
    )
    op.create_index("idx_entitlements_user_status", "signal_entitlements", ["user_id", "status"])
    op.create_index("idx_entitlements_source", "signal_entitlements", ["source_key"])


def downgrade():
    op.drop_index("idx_entitlements_source", table_name="signal_entitlements")
    op.drop_index("idx_entitlements_user_status", table_name="signal_entitlements")
    op.drop_table("signal_entitlements")
