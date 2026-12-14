"""V0.5 收益数据：新增 signal_deals（成交流水）+ signal_account_meta（账号元信息）

- 按 deal_ticket 全局去重，历史永久保留，只增不改不删。
- source_key 为账号登录号字符串，不建物理外键：线上 signal_sources 表由外部
  系统维护，结构不在本工程内，避免迁移顺序耦合。
- 全用通用 SQLAlchemy 类型，PostgreSQL / SQLite 均可建表（便于本地验证）。

Revision ID: 0003
Revises: 0002
Create Date: 2026-12-10
"""
from alembic import op
import sqlalchemy as sa

revision = "0003"
down_revision = "0002"
branch_labels = None
depends_on = None


NUM = sa.Numeric(20, 4)


def upgrade():
    op.create_table(
        "signal_deals",
        sa.Column("id", sa.Integer(), primary_key=True, autoincrement=True),
        sa.Column("deal_ticket", sa.String(64), nullable=False),
        sa.Column("source_key", sa.String(64), nullable=False),
        sa.Column("account_login", sa.String(64), nullable=True),
        sa.Column("server", sa.String(128), nullable=True),
        sa.Column("currency", sa.String(16), nullable=True),
        sa.Column("time_iso", sa.String(32), nullable=True),
        sa.Column("time_msc", sa.BigInteger(), nullable=False, server_default="0"),
        sa.Column("symbol", sa.String(32), nullable=True),
        sa.Column("side", sa.String(16), nullable=True),
        sa.Column("entry", sa.String(16), nullable=True),
        sa.Column("volume", NUM, nullable=False, server_default="0"),
        sa.Column("price", sa.Numeric(24, 8), nullable=False, server_default="0"),
        sa.Column("profit", NUM, nullable=False, server_default="0"),
        sa.Column("swap", NUM, nullable=False, server_default="0"),
        sa.Column("commission", NUM, nullable=False, server_default="0"),
        sa.Column("position_id", sa.String(64), nullable=True),
        sa.Column(
            "imported_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.func.now(),
        ),
        sa.UniqueConstraint("deal_ticket", name="uq_signal_deals_ticket"),
    )
    op.create_index(
        "idx_signal_deals_source_time",
        "signal_deals",
        ["source_key", "time_msc"],
    )

    op.create_table(
        "signal_account_meta",
        sa.Column("source_key", sa.String(64), primary_key=True),
        sa.Column("account_login", sa.String(64), nullable=True),
        sa.Column("server", sa.String(128), nullable=True),
        sa.Column("currency", sa.String(16), nullable=True),
        sa.Column("balance", NUM, nullable=False, server_default="0"),
        sa.Column("as_of", sa.String(32), nullable=True),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.func.now(),
        ),
    )


def downgrade():
    op.drop_table("signal_account_meta")
    op.drop_index("idx_signal_deals_source_time", table_name="signal_deals")
    op.drop_table("signal_deals")
