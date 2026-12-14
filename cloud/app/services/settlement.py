# -*- coding: utf-8 -*-
"""整改 P0：激活原子结算服务。

用户拍板的核心规则：
- 付费发权益，激活才消耗并结算；激活即不可逆，未激活才能退。
- 结算净额 = 实付 - 券商折扣返现；返佣和分成按净额算（两者都按净额）。
- 费率按"激活时最新"，但必须一次性锁定同一版本 + 受益人，写进结算快照；
  后台之后改费率不影响历史账（这是审核报告强调的正确实现，与用户规则不冲突）。
- ≤80% 上限由 settlement_config_version 的 CheckConstraint 保证。
- 幂等：activation_id 与 order_id 均唯一；重复激活返回首次结果，不重复分钱。

激活事务（单 AsyncSession，调用方 commit）：
  1. 查幂等（activation_id / order_id）
  2. 验证订单快照（paid 凭据，由内部可信来源传入）
  3. 取最新费率配置版本
  4. 计算：cashback / base / agent / provider / platform
  5. 写 activation_event
  6. 写 settlement_record（快照）
  7. 三笔入账：客户返现、代理返佣、信号方分成（各带幂等键）
全部在同一个事务内，任一步失败整体回滚。
"""
from __future__ import annotations

import json
import uuid
from dataclasses import dataclass
from decimal import Decimal, ROUND_HALF_UP

from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from ..ledger_models import (
    ActivationEvent, SettlementConfigVersion, SettlementRecord,
)
from .ledger import credit, ZERO

Q2 = Decimal("0.01")
Q6 = Decimal("0.000001")


def _d(v) -> Decimal:
    return v if isinstance(v, Decimal) else Decimal(str(v))


def _q6(v: Decimal) -> Decimal:
    return v.quantize(Q6, rounding=ROUND_HALF_UP)


@dataclass
class OrderCredential:
    """内部服务签名传入的订单凭据（激活时可信来源，非客户端直接构造）。"""
    order_id: str
    user_id: uuid.UUID
    source_key: str
    paid_usdt: Decimal          # 实付
    cashback_usdt: Decimal = ZERO  # 券商折扣返现
    agent_user_id: uuid.UUID | None = None
    provider_user_id: uuid.UUID | None = None


@dataclass
class ActivationResult:
    settlement: SettlementRecord
    created: bool  # True=本次新建，False=命中幂等返回已有


async def _latest_config(db: AsyncSession) -> SettlementConfigVersion:
    cfg = await db.scalar(
        select(SettlementConfigVersion).order_by(SettlementConfigVersion.version.desc())
    )
    if cfg is None:
        raise RuntimeError("no settlement config version; run seed first")
    return cfg


async def seed_default_config(db: AsyncSession, admin_id=None) -> SettlementConfigVersion:
    """初始化默认费率版本 v1（20%/20%，上限 80%），幂等。"""
    exists = await db.scalar(select(SettlementConfigVersion).limit(1))
    if exists:
        return exists
    cfg = SettlementConfigVersion(
        id=uuid.uuid4(), version=1,
        agent_rate=Decimal("0.2000"), provider_rate=Decimal("0.2000"),
        rebate_cap=Decimal("1.0000"),
        created_by_admin_id=admin_id, note="默认费率：代理20% 信号方20% 合计40%",
    )
    db.add(cfg)
    await db.flush()
    return cfg


def compute_split(
    *, paid: Decimal, cashback: Decimal, agent_rate: Decimal,
    provider_rate: Decimal,
) -> dict:
    """纯函数：算清各方金额，便于单测。返回已 quantize 的 Decimal。"""
    paid = _d(paid)
    cashback = _d(cashback)
    base = max(ZERO, paid - cashback)  # 净额
    agent = _q6(base * _d(agent_rate))
    provider = _q6(base * _d(provider_rate))
    platform = _q6(base - agent - provider)
    return {
        "paid": _q6(paid),
        "cashback": _q6(cashback),
        "base": _q6(base),
        "agent": agent,
        "provider": provider,
        "platform": platform,
    }


async def activate(
    db: AsyncSession, *, cred: OrderCredential, activation_id: str,
    from_account: str, broker_server: str | None, jwt_user_id: uuid.UUID,
    nonce: str | None = None,
) -> ActivationResult:
    """激活结算（调用方负责 commit；本函数不 commit）。"""
    # 1) 幂等：activation_id 或 order_id 已有 → 返回原结算
    by_act = await db.scalar(
        select(SettlementRecord).where(SettlementRecord.activation_id == activation_id)
    )
    if by_act is None:
        by_act = await db.scalar(
            select(SettlementRecord).where(SettlementRecord.order_id == cred.order_id)
        )
    if by_act is not None:
        return ActivationResult(settlement=by_act, created=False)

    # 2) 校验登录态：JWT 用户必须是订单所属用户
    if jwt_user_id != cred.user_id:
        raise PermissionError("jwt user does not own the order")

    # 3) 冻结最新费率版本（一次性锁定，整笔交易用同一版本）
    cfg = await _latest_config(db)

    # 4) 计算
    split = compute_split(
        paid=cred.paid_usdt, cashback=cred.cashback_usdt,
        agent_rate=cfg.agent_rate, provider_rate=cfg.provider_rate,
    )

    # 5) 写激活事件（唯一约束兜底重复）
    act = ActivationEvent(
        id=uuid.uuid4(), activation_id=activation_id, order_id=cred.order_id,
        user_id=cred.user_id, source_key=cred.source_key,
        from_account=from_account, broker_server=broker_server,
        jwt_user_id=jwt_user_id, nonce=nonce, status="settled",
    )
    db.add(act)
    try:
        await db.flush()
    except IntegrityError as exc:
        # 并发下另一个请求已激活：回滚本次并返回已有结果
        raise DuplicateActivation(str(exc)) from exc

    # 6) 写结算快照
    snapshot = {
        "paid_usdt": str(split["paid"]),
        "cashback_usdt": str(split["cashback"]),
        "settlement_base_usdt": str(split["base"]),
        "agent_rate": str(cfg.agent_rate),
        "provider_rate": str(cfg.provider_rate),
        "agent_user_id": str(cred.agent_user_id) if cred.agent_user_id else None,
        "provider_user_id": str(cred.provider_user_id) if cred.provider_user_id else None,
        "config_version": cfg.version,
    }
    rec = SettlementRecord(
        id=uuid.uuid4(), order_id=cred.order_id, activation_id=activation_id,
        user_id=cred.user_id, source_key=cred.source_key,
        config_version=cfg.version,
        agent_user_id=cred.agent_user_id, provider_user_id=cred.provider_user_id,
        paid_usdt=split["paid"], cashback_usdt=split["cashback"],
        settlement_base_usdt=split["base"],
        agent_rate=cfg.agent_rate, agent_amount_usdt=split["agent"],
        provider_rate=cfg.provider_rate, provider_amount_usdt=split["provider"],
        platform_amount_usdt=split["platform"],
        status="settled", snapshot_json=json.dumps(snapshot, ensure_ascii=False),
    )
    db.add(rec)
    try:
        await db.flush()
    except IntegrityError as exc:
        raise DuplicateActivation(str(exc)) from exc

    # 7) 三笔入账（各带幂等键；回冲/重试不会重复）
    # 客户券商返现
    if split["cashback"] > 0:
        await credit(
            db, user_id=cred.user_id, amount=split["cashback"],
            business_type="cashback", idempotency_key=f"cashback:{cred.order_id}",
            order_id=cred.order_id, source_ref=activation_id,
        )
    # 代理返佣
    if split["agent"] > 0 and cred.agent_user_id is not None:
        await credit(
            db, user_id=cred.agent_user_id, amount=split["agent"],
            business_type="rebate", idempotency_key=f"rebate:{cred.order_id}",
            order_id=cred.order_id, source_ref=activation_id,
        )
    # 信号方分成
    if split["provider"] > 0 and cred.provider_user_id is not None:
        await credit(
            db, user_id=cred.provider_user_id, amount=split["provider"],
            business_type="provider_share", idempotency_key=f"provider:{cred.order_id}",
            order_id=cred.order_id, source_ref=activation_id,
        )

    return ActivationResult(settlement=rec, created=True)


class DuplicateActivation(RuntimeError):
    """并发重复激活，调用方应回滚并重试读取已有结算。"""
