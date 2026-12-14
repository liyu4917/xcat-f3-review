# -*- coding: utf-8 -*-
"""整改开发 P0：资金账本 / 激活原子性 / 费率快照 的数据模型。

设计原则（对齐独立审核报告 + 用户已拍板规则）：
- 钱包不是单一余额数字，而是 available / frozen / debt 三账 + 不可变流水 wallet_ledger。
- 回冲不足部分记 debt（负债），绝不把余额改成负数；后续入账优先偿还负债。
- 每个订单只能激活一次、只能结算一次：activation_event.order_id 与
  settlement_record.order_id 均为 UNIQUE，从数据库层面挡住重复分钱。
- 费率在激活那一刻一次性锁定成版本快照（settlement_config_version + 结算记录里的
  费率字段），后台后续改费率不影响历史账。
- 所有金额用 Numeric(20,6) 精确十进制；快照用 Text 存 JSON 字符串，兼容 PG 与 SQLite
  测试环境（不用 JSONB，避免本地 aiosqlite 建表失败）。
- 私钥 / 签名材料绝不入库、不进本模块；这里只有账务数字。

衔接点（等支付第四刀落地后处理）：
- 本模块不物理依赖 orders 表（线上库暂无该表），order_id 用字符串解耦，
  与既有 agent_commissions.order_id 的设计哲学一致。
- 激活时的"订单已付款"凭据由内部服务以签名订单快照传入，等真实 orders 表存在后
  再在该处加物理校验，不改本模块的表结构。
"""
from __future__ import annotations

import uuid
from datetime import datetime
from decimal import Decimal

from sqlalchemy import (
    CheckConstraint, DateTime, ForeignKey, Index, Integer, Numeric, String, Text,
    UniqueConstraint, Uuid, func, text,
)
from sqlalchemy.orm import Mapped, mapped_column

from .db_base import Base


class Wallet(Base):
    """用户 USDT 钱包：可用 / 冻结 / 负债 三账分离 + 乐观锁版本。

    不变式：available >= 0, frozen >= 0, debt >= 0。
    提现冻结时 available->frozen；打款完成 frozen 扣减；回冲不足部分进 debt。
    """
    __tablename__ = "wallets"
    __table_args__ = (
        CheckConstraint("available_usdt >= 0", name="ck_wallets_available_nonneg"),
        CheckConstraint("frozen_usdt >= 0", name="ck_wallets_frozen_nonneg"),
        CheckConstraint("debt_usdt >= 0", name="ck_wallets_debt_nonneg"),
        CheckConstraint("version >= 0", name="ck_wallets_version_nonneg"),
    )

    user_id: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True), ForeignKey("users.id"), primary_key=True
    )
    available_usdt: Mapped[Decimal] = mapped_column(
        Numeric(20, 6), nullable=False, server_default=text("0")
    )
    frozen_usdt: Mapped[Decimal] = mapped_column(
        Numeric(20, 6), nullable=False, server_default=text("0")
    )
    debt_usdt: Mapped[Decimal] = mapped_column(
        Numeric(20, 6), nullable=False, server_default=text("0")
    )
    lifetime_earned_usdt: Mapped[Decimal] = mapped_column(
        Numeric(20, 6), nullable=False, server_default=text("0")
    )
    lifetime_withdrawn_usdt: Mapped[Decimal] = mapped_column(
        Numeric(20, 6), nullable=False, server_default=text("0")
    )
    version: Mapped[int] = mapped_column(Integer, nullable=False, server_default=text("0"))
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class WalletLedger(Base):
    """不可变资金流水：每一笔入账 / 出账 / 回冲都留痕。

    - idempotency_key UNIQUE：同一业务事件无论重试多少次只入账一次。
    - reverse_of 指向被回冲的原流水；回冲本身也是一条独立流水，不改原流水。
    - direction=credit 表示钱包 +amount，debit 表示 -amount（amount 恒为正）。
    - 应用层禁止 update/delete；PG 可另加只读 trigger（可选加固）。
    """
    __tablename__ = "wallet_ledger"
    __table_args__ = (
        CheckConstraint("amount_usdt > 0", name="ck_wallet_ledger_amount_pos"),
        CheckConstraint("direction IN ('credit','debit')", name="ck_wallet_ledger_direction"),
        CheckConstraint(
            "business_type IN ('rebate','provider_share','cashback','debt_repay',"
            "'withdraw_freeze','withdraw_burn','withdraw_release','reversal',"
            "'manual_adjust')",
            name="ck_wallet_ledger_business_type",
        ),
        UniqueConstraint("idempotency_key", name="uq_wallet_ledger_idem"),
        Index("idx_wallet_ledger_user", "user_id", "created_at"),
        Index("idx_wallet_ledger_order", "order_id"),
        Index("idx_wallet_ledger_reverse", "reverse_of"),
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4)
    user_id: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True), ForeignKey("users.id"), nullable=False
    )
    order_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    direction: Mapped[str] = mapped_column(String(8), nullable=False)
    amount_usdt: Mapped[Decimal] = mapped_column(Numeric(20, 6), nullable=False)
    business_type: Mapped[str] = mapped_column(String(24), nullable=False)
    source_ref: Mapped[str | None] = mapped_column(String(128), nullable=True)
    idempotency_key: Mapped[str] = mapped_column(String(128), nullable=False)
    reverse_of: Mapped[uuid.UUID | None] = mapped_column(Uuid(as_uuid=True), nullable=True)
    balance_after_usdt: Mapped[Decimal] = mapped_column(
        Numeric(20, 6), nullable=False, server_default=text("0")
    )
    note: Mapped[str | None] = mapped_column(String(200), nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class ActivationEvent(Base):
    """激活事件：一次性、幂等。

    - activation_id UNIQUE：客户端重试带同一个 id 返回原结果，不重复结算。
    - order_id UNIQUE：一个订单只能激活一次（即使换 activation_id 也不行）。
    - from_account/broker_server：本次激活声称的从账号（配合 nonce 挑战校验归属）。
    """
    __tablename__ = "activation_events"
    __table_args__ = (
        UniqueConstraint("activation_id", name="uq_activation_activation_id"),
        UniqueConstraint("order_id", name="uq_activation_order_id"),
        Index("idx_activation_user", "user_id", "created_at"),
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4)
    activation_id: Mapped[str] = mapped_column(String(96), nullable=False)
    order_id: Mapped[str] = mapped_column(String(64), nullable=False)
    user_id: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True), ForeignKey("users.id"), nullable=False
    )
    source_key: Mapped[str] = mapped_column(String(64), nullable=False)
    from_account: Mapped[str] = mapped_column(String(64), nullable=False)
    broker_server: Mapped[str | None] = mapped_column(String(128), nullable=True)
    jwt_user_id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), nullable=False)
    nonce: Mapped[str | None] = mapped_column(String(96), nullable=True)
    status: Mapped[str] = mapped_column(String(16), nullable=False, server_default=text("'settled'"))
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class SettlementConfigVersion(Base):
    """费率配置版本：每次后台改费率生成新版本，历史版本不可改。

    - version 单调递增。
    - 代理返佣率、信号方分成率均为 0-1 区间（对应 20%-50%）。
    - 两者合计上限 80%（用户已拍板），在保存新版本时校验。
    """
    __tablename__ = "settlement_config_versions"
    __table_args__ = (
        CheckConstraint("agent_rate >= 0 AND agent_rate <= 1", name="ck_scv_agent_rate"),
        CheckConstraint("provider_rate >= 0 AND provider_rate <= 1", name="ck_scv_provider_rate"),
        CheckConstraint(
            "agent_rate + provider_rate <= 0.8", name="ck_scv_rate_sum_cap"
        ),
        UniqueConstraint("version", name="uq_scv_version"),
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4)
    version: Mapped[int] = mapped_column(Integer, nullable=False)
    agent_rate: Mapped[Decimal] = mapped_column(
        Numeric(5, 4), nullable=False, server_default=text("0.2000")
    )
    provider_rate: Mapped[Decimal] = mapped_column(
        Numeric(5, 4), nullable=False, server_default=text("0.2000")
    )
    rebate_cap: Mapped[Decimal] = mapped_column(
        Numeric(5, 4), nullable=False, server_default=text("1.0000")
    )
    effective_from: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    created_by_admin_id: Mapped[uuid.UUID | None] = mapped_column(Uuid(as_uuid=True), nullable=True)
    note: Mapped[str | None] = mapped_column(String(200), nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class SettlementRecord(Base):
    """结算快照：激活那一刻把费率 + 受益人 + 各方金额全部写死。

    - order_id UNIQUE：一个订单只有一条最终结算，后续改配置不影响这里。
    - config_version 指向当时的 settlement_config_version.version。
    - status: settled（正常）/ reversed（异常回冲，不是客户退款）。
    """
    __tablename__ = "settlement_records"
    __table_args__ = (
        UniqueConstraint("order_id", name="uq_settlement_order_id"),
        CheckConstraint("paid_usdt >= 0", name="ck_settlement_paid_nonneg"),
        CheckConstraint("cashback_usdt >= 0", name="ck_settlement_cashback_nonneg"),
        CheckConstraint("settlement_base_usdt >= 0", name="ck_settlement_base_nonneg"),
        CheckConstraint("agent_amount_usdt >= 0", name="ck_settlement_agent_nonneg"),
        CheckConstraint("provider_amount_usdt >= 0", name="ck_settlement_provider_nonneg"),
        CheckConstraint("platform_amount_usdt >= 0", name="ck_settlement_platform_nonneg"),
        Index("idx_settlement_agent", "agent_user_id"),
        Index("idx_settlement_provider", "provider_user_id"),
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4)
    order_id: Mapped[str] = mapped_column(String(64), nullable=False)
    activation_id: Mapped[str] = mapped_column(String(96), nullable=False)
    user_id: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True), ForeignKey("users.id"), nullable=False
    )
    source_key: Mapped[str] = mapped_column(String(64), nullable=False)
    config_version: Mapped[int] = mapped_column(Integer, nullable=False)
    agent_user_id: Mapped[uuid.UUID | None] = mapped_column(Uuid(as_uuid=True), nullable=True)
    provider_user_id: Mapped[uuid.UUID | None] = mapped_column(Uuid(as_uuid=True), nullable=True)
    paid_usdt: Mapped[Decimal] = mapped_column(Numeric(20, 6), nullable=False)
    cashback_usdt: Mapped[Decimal] = mapped_column(
        Numeric(20, 6), nullable=False, server_default=text("0")
    )
    settlement_base_usdt: Mapped[Decimal] = mapped_column(Numeric(20, 6), nullable=False)
    agent_rate: Mapped[Decimal] = mapped_column(Numeric(5, 4), nullable=False)
    agent_amount_usdt: Mapped[Decimal] = mapped_column(
        Numeric(20, 6), nullable=False, server_default=text("0")
    )
    provider_rate: Mapped[Decimal] = mapped_column(Numeric(5, 4), nullable=False)
    provider_amount_usdt: Mapped[Decimal] = mapped_column(
        Numeric(20, 6), nullable=False, server_default=text("0")
    )
    platform_amount_usdt: Mapped[Decimal] = mapped_column(Numeric(20, 6), nullable=False)
    status: Mapped[str] = mapped_column(String(16), nullable=False, server_default=text("'settled'"))
    snapshot_json: Mapped[str | None] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


# 供增量建表脚本引用（不碰已有 8 张表）
LEDGER_TABLES = [
    Wallet.__table__,
    WalletLedger.__table__,
    ActivationEvent.__table__,
    SettlementConfigVersion.__table__,
    SettlementRecord.__table__,
]
