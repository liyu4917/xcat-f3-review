"""SQLAlchemy models mapped to the XCAT V1.3.5 schema and 5C payment extensions (migrations 001-012).

This module describes the database contract. It intentionally does not preserve
the v0.4.0 prototype's incompatible columns (is_admin, is_active,
password_version, max_devices, amount_usdt, admin_audit_logs, etc.).

UUID primary keys use client-side uuid4 defaults because the database schema
intentionally has no UUID server default. Commercial defaults are only those
explicitly defined by the database migrations.
"""
from __future__ import annotations

import uuid
from datetime import datetime
from decimal import Decimal
from typing import Any

from sqlalchemy import (
    BigInteger, Boolean, CHAR, CheckConstraint, DateTime, ForeignKey,
    ForeignKeyConstraint, Index, Integer, Numeric, String, Text, Uuid, UniqueConstraint,
    func, text,
)
from sqlalchemy.dialects.postgresql import INET, JSONB
from sqlalchemy.orm import Mapped, mapped_column, relationship

from .db_base import Base


def utcnow() -> datetime:
    """UTC helper for service code; database timestamp defaults remain server-side."""
    from datetime import timezone
    return datetime.now(timezone.utc)


class User(Base):
    """Customer account; administrative identities are stored separately."""

    __tablename__ = "users"

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4)
    email: Mapped[str] = mapped_column(String(254), nullable=False, unique=True)
    password_hash: Mapped[str] = mapped_column(String(128), nullable=False)
    status: Mapped[str] = mapped_column(String(16), nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    token_version: Mapped[int] = mapped_column(Integer, nullable=False, server_default=text("0"))
    nickname: Mapped[str | None] = mapped_column(String(50), nullable=True)
    # 代理体系（预留）：邀请人 + 本人邀请码。VIP 由权益表推导，代理由 agent_profiles 推导。
    inviter_id: Mapped[uuid.UUID | None] = mapped_column(Uuid(as_uuid=True), nullable=True)
    invite_code: Mapped[str | None] = mapped_column(String(32), nullable=True, unique=True)


class AdminUser(Base):
    """Back-office identity, separate from customer users."""

    __tablename__ = "admin_users"
    __table_args__ = (
        CheckConstraint("role IN ('super_admin','operator','finance')", name="ck_admin_users_role"),
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4)
    username: Mapped[str] = mapped_column(String(64), nullable=False, unique=True)
    password_hash: Mapped[str] = mapped_column(String(128), nullable=False)
    status: Mapped[str] = mapped_column(String(16), nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    role: Mapped[str] = mapped_column(String(16), nullable=False, server_default=text("'operator'"))

    actions: Mapped[list["AdminAction"]] = relationship(back_populates="admin")


class Plan(Base):
    """Commercial membership plan with independent account/source/device quotas."""

    __tablename__ = "plans"
    __table_args__ = (
        CheckConstraint("price_usdt >= 0"),
        CheckConstraint("quota_accounts >= 0"),
        CheckConstraint("quota_sources >= 0"),
        CheckConstraint("duration_days > 0", name="ck_plans_duration_days"),
        CheckConstraint("quota_devices >= 0", name="ck_plans_quota_devices"),
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    code: Mapped[str] = mapped_column(String(64), nullable=False, unique=True)
    name: Mapped[str] = mapped_column(String(128), nullable=False)
    price_usdt: Mapped[Decimal] = mapped_column(Numeric(18, 2), nullable=False)
    quota_accounts: Mapped[int] = mapped_column(Integer, nullable=False, server_default=text("0"))
    quota_sources: Mapped[int] = mapped_column(Integer, nullable=False, server_default=text("0"))
    is_listed: Mapped[bool] = mapped_column(Boolean, nullable=False, server_default=text("false"))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    duration_days: Mapped[int] = mapped_column(Integer, nullable=False)
    quota_devices: Mapped[int] = mapped_column(Integer, nullable=False, server_default=text("0"))

    orders: Mapped[list["Order"]] = relationship(back_populates="plan")
    subscriptions: Mapped[list["Subscription"]] = relationship(back_populates="plan")


class Order(Base):
    """Unified plan/signal order; plan_id and target_id are mutually exclusive."""

    __tablename__ = "orders"
    __table_args__ = (
        CheckConstraint("order_type IN ('plan','signal')"),
        UniqueConstraint("id", "user_id", name="uq_orders_id_user_id"),
        CheckConstraint("price_usdt >= 0"),
        CheckConstraint("status IN ('pending','paid','refunded','payment_revoked')"),
        CheckConstraint(
            "(provider_id IS NULL AND provider_protocol_version IS NULL "
            "AND agreement_snapshot_ref IS NULL AND agreement_snapshot IS NULL "
            "AND agreement_snapshot_hash IS NULL) OR "
            "(provider_id IS NOT NULL AND provider_protocol_version IS NOT NULL "
            "AND agreement_snapshot_ref IS NOT NULL AND agreement_snapshot IS NOT NULL "
            "AND agreement_snapshot_hash IS NOT NULL)",
            name="ck_provider_snapshot_complete",
        ),
        CheckConstraint(
            "(order_type = 'plan' AND plan_id IS NOT NULL AND target_id IS NULL) OR "
            "(order_type = 'signal' AND plan_id IS NULL AND target_id IS NOT NULL)",
            name="ck_orders_target_exclusive",
        ),
        ForeignKeyConstraint(
            ["agreement_snapshot_ref", "provider_id", "provider_protocol_version"],
            ["provider_agreements.id", "provider_agreements.provider_id", "provider_agreements.version"],
            name="fk_order_agreement_snapshot",
        ),
        Index("uq_orders_order_no", "order_no", unique=True),
        Index(
            "uq_orders_pending_plan", "user_id", "plan_id", unique=True,
            postgresql_where=text("status = 'pending' AND order_type = 'plan'"),
        ),
        Index(
            "uq_orders_pending_signal", "user_id", "target_id", unique=True,
            postgresql_where=text("status = 'pending' AND order_type = 'signal'"),
        ),
        Index(
            "uq_orders_payment_callback", "payment_callback_id", unique=True,
            postgresql_where=text("payment_callback_id IS NOT NULL"),
        ),
        Index("idx_orders_user_status", "user_id", "status"),
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4)
    user_id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), ForeignKey("users.id"), nullable=False)
    order_type: Mapped[str] = mapped_column(String(8), nullable=False)
    target_id: Mapped[uuid.UUID | None] = mapped_column(Uuid(as_uuid=True), ForeignKey("signal_sources.source_id"), nullable=True)
    price_usdt: Mapped[Decimal] = mapped_column(Numeric(18, 2), nullable=False)
    status: Mapped[str] = mapped_column(String(16), nullable=False)
    payment_callback_id: Mapped[str | None] = mapped_column(String(128), nullable=True)
    provider_id: Mapped[uuid.UUID | None] = mapped_column(Uuid(as_uuid=True), ForeignKey("providers.provider_id"), nullable=True)
    provider_protocol_version: Mapped[int | None] = mapped_column(Integer, nullable=True)
    agreement_snapshot_ref: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    agreement_snapshot: Mapped[dict[str, Any] | None] = mapped_column(JSONB, nullable=True)
    agreement_snapshot_hash: Mapped[str | None] = mapped_column(CHAR(64), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    paid_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    plan_id: Mapped[int | None] = mapped_column(BigInteger, ForeignKey("plans.id"), nullable=True)
    order_no: Mapped[str] = mapped_column(String(64), nullable=False)
    note: Mapped[str | None] = mapped_column(Text, nullable=True)
    plan_snapshot: Mapped[dict[str, Any] | None] = mapped_column(JSONB, nullable=True)
    plan_snapshot_hash: Mapped[str | None] = mapped_column(CHAR(64), nullable=True)

    plan: Mapped[Plan | None] = relationship(back_populates="orders")
    payment_intent: Mapped["PaymentIntent | None"] = relationship(
        back_populates="order", uselist=False
    )


class PaymentAddressCursor(Base):
    """Atomic derivation cursor, scoped to an immutable wallet version."""

    __tablename__ = "payment_address_cursors"
    __table_args__ = (
        CheckConstraint("wallet_key ~ '^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$'", name="ck_payment_address_cursors_wallet_key"),
        CheckConstraint("derivation_path = 'm/44''/60''/0''/0'", name="ck_payment_address_cursors_derivation_path"),
        CheckConstraint("next_index BETWEEN 0 AND 2147483648", name="ck_payment_address_cursors_next_index"),
    )

    wallet_key: Mapped[str] = mapped_column(String(64), primary_key=True)
    derivation_path: Mapped[str] = mapped_column(String(128), primary_key=True)
    next_index: Mapped[int] = mapped_column(BigInteger, nullable=False, server_default=text("0"))
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())


class PaymentIntent(Base):
    """One immutable receive-address assignment per order."""

    __tablename__ = "payment_intents"
    __table_args__ = (
        ForeignKeyConstraint(["order_id", "user_id"], ["orders.id", "orders.user_id"], name="fk_payment_intents_order_user"),
        UniqueConstraint("wallet_key", "derivation_path", "derivation_index", name="payment_intents_wallet_key_derivation_path_derivation_index_key"),
        CheckConstraint("wallet_key ~ '^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$'", name="ck_payment_intents_wallet_key"),
        CheckConstraint("derivation_path = 'm/44''/60''/0''/0'", name="ck_payment_intents_derivation_path"),
        CheckConstraint("derivation_index BETWEEN 0 AND 2147483647", name="ck_payment_intents_derivation_index"),
        CheckConstraint("chain_id > 0", name="ck_payment_intents_chain_id"),
        CheckConstraint("token_contract ~ '^0x[a-fA-F0-9]{40}$'", name="ck_payment_intents_token_contract"),
        CheckConstraint("token_decimals BETWEEN 0 AND 36", name="ck_payment_intents_token_decimals"),
        CheckConstraint("receive_address ~ '^0x[a-fA-F0-9]{40}$'", name="ck_payment_intents_receive_address"),
        CheckConstraint("expected_amount_atomic > 0", name="ck_payment_intents_expected_amount"),
        CheckConstraint("received_amount_atomic >= 0", name="ck_payment_intents_received_amount"),
        CheckConstraint("status IN ('created','broadcasting','confirming','paid','underpaid','overpaid_review','expired','reorged','rejected')", name="ck_payment_intents_status"),
        CheckConstraint("required_confirmations > 0", name="ck_payment_intents_required_confirmations"),
        CheckConstraint("current_confirmations >= 0", name="ck_payment_intents_current_confirmations"),
        CheckConstraint("scan_through_block IS NULL OR scan_through_block >= scan_from_block", name="ck_payment_intents_scan_progress"),
        Index("idx_payment_intents_user_status", "user_id", "status", text("created_at DESC")),
        Index("idx_payment_intents_expiry", "status", "expires_at"),
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True)
    order_id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), nullable=False, unique=True)
    user_id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), ForeignKey("users.id"), nullable=False)
    wallet_key: Mapped[str] = mapped_column(String(64), nullable=False)
    derivation_path: Mapped[str] = mapped_column(String(128), nullable=False)
    derivation_index: Mapped[int] = mapped_column(BigInteger, nullable=False)
    chain_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    token_contract: Mapped[str] = mapped_column(String(42), nullable=False)
    token_symbol: Mapped[str] = mapped_column(String(16), nullable=False)
    token_decimals: Mapped[int] = mapped_column(Integer, nullable=False)
    receive_address: Mapped[str] = mapped_column(String(42), nullable=False, unique=True)
    expected_amount_atomic: Mapped[Decimal] = mapped_column(Numeric(78, 0), nullable=False)
    received_amount_atomic: Mapped[Decimal] = mapped_column(Numeric(78, 0), nullable=False, server_default=text("0"))
    status: Mapped[str] = mapped_column(String(24), nullable=False, server_default=text("'created'"))
    required_confirmations: Mapped[int] = mapped_column(Integer, nullable=False)
    current_confirmations: Mapped[int] = mapped_column(Integer, nullable=False, server_default=text("0"))
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    confirmed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    scan_from_block: Mapped[int] = mapped_column(BigInteger, nullable=False, server_default=text("0"))
    scan_through_block: Mapped[int | None] = mapped_column(BigInteger, nullable=True)

    order: Mapped[Order] = relationship(back_populates="payment_intent")


class Subscription(Base):
    """Membership entitlement history; multiple rows per user are allowed."""

    __tablename__ = "subscriptions"
    __table_args__ = (
        CheckConstraint("expires_at > starts_at"),
        Index("idx_subscriptions_user_status", "user_id", "status"),
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4)
    user_id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), ForeignKey("users.id"), nullable=False)
    plan_id: Mapped[int] = mapped_column(BigInteger, ForeignKey("plans.id"), nullable=False)
    source_order_id: Mapped[uuid.UUID | None] = mapped_column(
        Uuid(as_uuid=True), ForeignKey("orders.id"), nullable=True
    )
    status: Mapped[str] = mapped_column(String(16), nullable=False)
    starts_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())

    plan: Mapped[Plan] = relationship(back_populates="subscriptions")


class AdminAction(Base):
    """Administrative audit event linked to the independent admin identity."""

    __tablename__ = "admin_actions"
    __table_args__ = (Index("idx_admin_actions_admin", "admin_id", "created_at"),)

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4)
    admin_id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), ForeignKey("admin_users.id"), nullable=False)
    action_type: Mapped[str] = mapped_column(String(32), nullable=False)
    target_type: Mapped[str | None] = mapped_column(String(32), nullable=True)
    target_id: Mapped[uuid.UUID | None] = mapped_column(Uuid(as_uuid=True), nullable=True)
    payload: Mapped[dict[str, Any] | None] = mapped_column(JSONB, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    ip_address: Mapped[str | None] = mapped_column(INET, nullable=True)

    admin: Mapped[AdminUser] = relationship(back_populates="actions")


# Temporary symbol alias to keep legacy router imports loadable during the
# separate API-adaptation batch. It does not preserve the old field contract.
AdminAuditLog = AdminAction


# Register 5C operation tables on shared metadata for migrations and schema tests.
from .payment_operation_models import (  # noqa: E402,F401
    PaymentGasJob, PaymentOperationEvent, PaymentSweepJob,
)


class SignalDeal(Base):
    """信号源历史成交（V0.5 收益数据）。

    按 deal_ticket 全局去重、永久保留；source_key 为账号登录号字符串，
    不建物理外键（线上 signal_sources 表由外部系统维护，结构不在本工程内）。
    """
    __tablename__ = "signal_deals"
    __table_args__ = (
        UniqueConstraint("deal_ticket", name="uq_signal_deals_ticket"),
        Index("idx_signal_deals_source_time", "source_key", "time_msc"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    deal_ticket: Mapped[str] = mapped_column(String(64), nullable=False)
    source_key: Mapped[str] = mapped_column(String(64), nullable=False)
    account_login: Mapped[str | None] = mapped_column(String(64), nullable=True)
    server: Mapped[str | None] = mapped_column(String(128), nullable=True)
    currency: Mapped[str | None] = mapped_column(String(16), nullable=True)
    time_iso: Mapped[str | None] = mapped_column(String(32), nullable=True)
    time_msc: Mapped[int] = mapped_column(BigInteger, nullable=False, server_default=text("0"))
    symbol: Mapped[str | None] = mapped_column(String(32), nullable=True)
    side: Mapped[str | None] = mapped_column(String(16), nullable=True)
    entry: Mapped[str | None] = mapped_column(String(16), nullable=True)
    volume: Mapped[float] = mapped_column(Numeric(20, 4), nullable=False, server_default=text("0"))
    price: Mapped[float] = mapped_column(Numeric(24, 8), nullable=False, server_default=text("0"))
    profit: Mapped[float] = mapped_column(Numeric(20, 4), nullable=False, server_default=text("0"))
    swap: Mapped[float] = mapped_column(Numeric(20, 4), nullable=False, server_default=text("0"))
    commission: Mapped[float] = mapped_column(Numeric(20, 4), nullable=False, server_default=text("0"))
    position_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    imported_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class SignalEntitlement(Base):
    """用户×信号源订阅权益（第三刀门禁核心）。

    - 一个用户一个信号源一条权益，续费则延长期限并更新 max_followers。
    - source_key 为信号源账号登录号字符串，与 signal_deals 对齐，不建物理外键。
    - status: active（有效期内）/ expired（已到期）/ revoked（被撤销/退款）。
    - grant_source: manual（管理员）/ payment（链上支付）/ trial（免费推广）。
    - max_followers: 该权益允许的同时跟单账号数（套餐锁死）。
    """
    __tablename__ = "signal_entitlements"
    __table_args__ = (
        UniqueConstraint("user_id", "source_key", name="uq_entitlements_user_source"),
        Index("idx_entitlements_user_status", "user_id", "status"),
        Index("idx_entitlements_source", "source_key"),
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4)
    user_id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), ForeignKey("users.id"), nullable=False)
    source_key: Mapped[str] = mapped_column(String(64), nullable=False)
    max_followers: Mapped[int] = mapped_column(Integer, nullable=False, server_default=text("1"))
    status: Mapped[str] = mapped_column(String(16), nullable=False, server_default=text("'active'"))
    grant_source: Mapped[str] = mapped_column(String(16), nullable=False, server_default=text("'manual'"))
    starts_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    source_order_id: Mapped[uuid.UUID | None] = mapped_column(
        Uuid(as_uuid=True), nullable=True
    )
    note: Mapped[str | None] = mapped_column(String(200), nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class SignalAccountMeta(Base):
    """信号源账号元信息（期初余额/币种/更新时间），用于收益计算。"""
    __tablename__ = "signal_account_meta"

    source_key: Mapped[str] = mapped_column(String(64), primary_key=True)
    account_login: Mapped[str | None] = mapped_column(String(64), nullable=True)
    server: Mapped[str | None] = mapped_column(String(128), nullable=True)
    currency: Mapped[str | None] = mapped_column(String(16), nullable=True)
    balance: Mapped[float] = mapped_column(Numeric(20, 4), nullable=False, server_default=text("0"))
    as_of: Mapped[str | None] = mapped_column(String(32), nullable=True)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


# ---------------------------------------------------------------------------
# 代理体系（预留，先建表不算钱；支付第四刀上线后再启用佣金计算）
# ---------------------------------------------------------------------------

class AgentProfile(Base):
    """代理身份：由后台授予，一个用户最多一条代理档案。

    level: normal / core（预留分级，先只用 normal）
    status: active / suspended（冻结后不再计新佣金）
    commission_rate: 佣金比例（0-1），默认 0.10，后台可改
    """
    __tablename__ = "agent_profiles"
    __table_args__ = (
        Index("idx_agent_profiles_user", "user_id"),
        Index("idx_agent_profiles_status", "status"),
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4)
    user_id: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True), ForeignKey("users.id"), nullable=False, unique=True
    )
    level: Mapped[str] = mapped_column(String(16), nullable=False, server_default=text("'normal'"))
    commission_rate: Mapped[Decimal] = mapped_column(
        Numeric(5, 4), nullable=False, server_default=text("0.1000")
    )
    status: Mapped[str] = mapped_column(String(16), nullable=False, server_default=text("'active'"))
    joined_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class AgentCommission(Base):
    """代理佣金流水：被邀请人每笔 paid 订单记一条（支付上线后启用）。

    status: pending（待结算）/ settled（已结算）/ reversed（退款回冲）
    order_id 用字符串存储，物理订单表由支付链路维护，这里不建外键解耦。
    """
    __tablename__ = "agent_commissions"
    __table_args__ = (
        UniqueConstraint("agent_id", "order_id", name="uq_commission_agent_order"),
        Index("idx_commission_agent", "agent_id"),
        Index("idx_commission_invited", "invited_user_id"),
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4)
    agent_id: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True), ForeignKey("agent_profiles.id"), nullable=False
    )
    invited_user_id: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True), ForeignKey("users.id"), nullable=False
    )
    order_id: Mapped[str] = mapped_column(String(64), nullable=False)
    amount_usdt: Mapped[Decimal] = mapped_column(
        Numeric(20, 6), nullable=False, server_default=text("0")
    )
    rate: Mapped[Decimal] = mapped_column(
        Numeric(5, 4), nullable=False, server_default=text("0.1000")
    )
    status: Mapped[str] = mapped_column(String(16), nullable=False, server_default=text("'pending'"))
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
