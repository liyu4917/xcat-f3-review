# -*- coding: utf-8 -*-
"""整改 P1：持仓上云 / 平仓保护 / 反作弊 / 券商账号归属 数据模型。

对齐独立审核报告维度 4（平仓保护可执行性）与维度 3（攻击欺诈）：
- account_position_snapshots：客户端上报的持仓快照，单调递增序号 + 新鲜度判定；
  断线/超时/旧快照一律标记 UNKNOWN，绝不当成空仓。
- activation_nonce：激活上报的一次性挑战，防伪造/重放（机器码不参与，换机不卡）。
- broker_account_identity：券商交易账号唯一归属（server+login 联合识别），
  防同一账号换邮箱重复申请返现资格。
- risk_event：反作弊风险评分事件，异常佣金先待审核不可提现。
- promotion_version：推广价版本历史（下架时间、锁价周期），支持平仓保护。

不碰快车道：本模块只读客户端上报的持仓快照，不介入 EA→relay→copy_engine。
"""
from __future__ import annotations

import uuid
from datetime import datetime

from sqlalchemy import (
    CheckConstraint, DateTime, Index, Integer, Numeric, String, Text,
    UniqueConstraint, Uuid, func, text,
)
from sqlalchemy.orm import Mapped, mapped_column

from .db_base import Base


class AccountPositionSnapshot(Base):
    """跟单账号持仓快照（客户端上报，服务端取最近一次可信快照）。

    - seq 单调递增：拒绝旧序号覆盖新序号（防重放/乱序）。
    - freshness：snapshot_at 距 now 超过阈值 → STALE，不得判空仓。
    - connection_status：online/offline/unknown；非 online 一律保守处理。
    - position_count / position_volume 同时为 0 且快照新鲜、在线，才能认定空仓。
    """
    __tablename__ = "account_position_snapshots"
    __table_args__ = (
        CheckConstraint("seq >= 0", name="ck_pos_snapshot_seq"),
        CheckConstraint("position_count >= 0", name="ck_pos_snapshot_count"),
        CheckConstraint("position_volume >= 0", name="ck_pos_snapshot_volume"),
        CheckConstraint(
            "connection_status IN ('online','offline','unknown')",
            name="ck_pos_snapshot_conn",
        ),
        UniqueConstraint("mapping_id", "seq", name="uq_pos_snapshot_mapping_seq"),
        Index("idx_pos_snapshot_latest", "mapping_id", "seq"),
        Index("idx_pos_snapshot_user", "user_id", "source_key"),
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4)
    user_id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), nullable=False)
    subscription_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    mapping_id: Mapped[str] = mapped_column(String(96), nullable=False)
    source_key: Mapped[str] = mapped_column(String(64), nullable=False)
    from_account: Mapped[str] = mapped_column(String(64), nullable=False)
    broker_server: Mapped[str | None] = mapped_column(String(128), nullable=True)
    seq: Mapped[int] = mapped_column(Integer, nullable=False)
    position_count: Mapped[int] = mapped_column(Integer, nullable=False, server_default=text("0"))
    position_volume: Mapped[Numeric] = mapped_column(
        Numeric(20, 4), nullable=False, server_default=text("0")
    )
    connection_status: Mapped[str] = mapped_column(
        String(12), nullable=False, server_default=text("'unknown'")
    )
    snapshot_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    received_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    note: Mapped[str | None] = mapped_column(String(200), nullable=True)


class ActivationNonce(Base):
    """激活上报一次性挑战（防伪造/重放）。

    - nonce 随机、短有效期、一次性消费（consumed=True）。
    - 绑定 user / account / source / order，防止挪用到别的绑定。
    - 机器码不参与校验（用户已拍板：换电脑不卡），仅 JWT 登录态 + 从账号归属。
    """
    __tablename__ = "activation_nonces"
    __table_args__ = (
        UniqueConstraint("nonce", name="uq_activation_nonce"),
        Index("idx_nonce_user", "user_id", "expires_at"),
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4)
    nonce: Mapped[str] = mapped_column(String(96), nullable=False)
    user_id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), nullable=False)
    order_id: Mapped[str] = mapped_column(String(64), nullable=False)
    source_key: Mapped[str] = mapped_column(String(64), nullable=False)
    from_account: Mapped[str] = mapped_column(String(64), nullable=False)
    broker_server: Mapped[str | None] = mapped_column(String(128), nullable=True)
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    consumed: Mapped[bool] = mapped_column(
        String(1), nullable=False, server_default=text("'0'")
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class BrokerAccountIdentity(Base):
    """券商交易账号唯一归属（server + login 联合识别）。

    - 同一 (broker_server, trading_login) 只能归属一个有效会员。
    - 更换归属必须走超管审核 + 旧关系失效 + 审计。
    - 姓名加密保存（本模型只存密文字段）；前台脱敏。
    """
    __tablename__ = "broker_account_identities"
    __table_args__ = (
        UniqueConstraint("broker_server", "trading_login", name="uq_broker_identity"),
        Index("idx_broker_identity_user", "verified_user_id"),
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4)
    broker_server: Mapped[str] = mapped_column(String(128), nullable=False)
    trading_login: Mapped[str] = mapped_column(String(64), nullable=False)
    verified_user_id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), nullable=False)
    verified_name_enc: Mapped[str | None] = mapped_column(Text, nullable=True)
    verification_status: Mapped[str] = mapped_column(
        String(16), nullable=False, server_default=text("'pending'")
    )
    verified_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    verified_by_admin_id: Mapped[uuid.UUID | None] = mapped_column(Uuid(as_uuid=True), nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class RiskEvent(Base):
    """反作弊风险事件：风险评分 + 异常佣金待审核标记。

    - 不凭单一 IP 判死（家庭/公司/VPS 共用 IP）；用多维度评分。
    - 命中后相关佣金进 held 状态，不自动可提现，需人工复核。
    """
    __tablename__ = "risk_events"
    __table_args__ = (
        CheckConstraint("score >= 0 AND score <= 100", name="ck_risk_score"),
        Index("idx_risk_user", "user_id", "created_at"),
        Index("idx_risk_order", "order_id"),
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4)
    user_id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), nullable=False)
    order_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    event_type: Mapped[str] = mapped_column(String(32), nullable=False)
    score: Mapped[int] = mapped_column(Integer, nullable=False, server_default=text("0"))
    detail_json: Mapped[str | None] = mapped_column(Text, nullable=True)
    status: Mapped[str] = mapped_column(
        String(16), nullable=False, server_default=text("'open'")
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class PromotionVersion(Base):
    """推广价版本（信号源层面上线推广）。

    - 免费/折扣价；下架由信号方定；折扣按约定周期锁价承诺。
    - 宣布下架不立即切价：只要账号还有持仓，推广价延续到空仓（平仓保护）。
    """
    __tablename__ = "promotion_versions"
    __table_args__ = (
        CheckConstraint("discount_rate >= 0 AND discount_rate <= 1", name="ck_promo_discount"),
        Index("idx_promo_source", "source_key", "version"),
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4)
    source_key: Mapped[str] = mapped_column(String(64), nullable=False)
    version: Mapped[int] = mapped_column(Integer, nullable=False)
    price_usdt: Mapped[Numeric] = mapped_column(Numeric(18, 2), nullable=False)
    discount_rate: Mapped[Numeric] = mapped_column(
        Numeric(5, 4), nullable=False, server_default=text("0")
    )
    is_free: Mapped[bool] = mapped_column(
        String(1), nullable=False, server_default=text("'0'")
    )
    lock_months: Mapped[int | None] = mapped_column(Integer, nullable=True)
    status: Mapped[str] = mapped_column(
        String(16), nullable=False, server_default=text("'active'")
    )
    announced_delist_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


GUARD_TABLES = [
    AccountPositionSnapshot.__table__,
    ActivationNonce.__table__,
    BrokerAccountIdentity.__table__,
    RiskEvent.__table__,
    PromotionVersion.__table__,
]
