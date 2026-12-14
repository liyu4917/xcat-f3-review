# -*- coding: utf-8 -*-
"""整改 P0/P1 HTTP 接口（独立 router，不改动现有任何路由）。

- POST /api/ledger/nonce      申请激活用一次性挑战（需登录）
- POST /api/ledger/activate   激活上报 → 原子结算（需登录 + nonce + 服务端签名订单凭据）
- GET  /api/ledger/wallet     我的钱包余额/流水（需登录）
- POST /api/positions/report  上报持仓快照（需登录）
- GET  /api/positions/verdict 查询某映射的平仓保护判定（需登录）

安全设计（fail-closed）：
- 激活金额绝不采信客户端直传。credential 必须是服务端用 HMAC 签名的订单快照
  （支付刀落地后由支付服务签发）；签名无效 → 403。当前支付未接，默认没有签发方，
  接口会明确拒绝，不会留下"传金额就发钱"的漏洞。
- 从账号归属：nonce 绑定 user/order/source/account，一次性消费。
- 机器码不参与激活（用户拍板：换电脑不卡）。

幂等：activation_id / order_id 双唯一；重复上报返回首次结算结果。
"""
from __future__ import annotations

import uuid
from datetime import datetime

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, Field
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from ..database import get_db
from ..guard_models import AccountPositionSnapshot
from ..ledger_models import SettlementRecord, Wallet, WalletLedger
from ..models import User, utcnow
from ..services.ledger import InsufficientBalance
from ..services.nonce import consume_nonce, issue_nonce
from ..services.positions import latest_snapshot, record_snapshot, judge_snapshot
from ..services.settlement import (
    OrderCredential, activate, DuplicateActivation, seed_default_config,
)
# 第四刀：订单凭据统一由 payment_credential 签发/验签，避免两套实现漂移。
from ..services.payment_credential import (
    verify_credential as _verify_credential,
    parse_credential,
)
from .auth import get_current_user

router = APIRouter(tags=["结算账本"])


# ---------- nonce ----------

class NonceIn(BaseModel):
    order_id: str = Field(min_length=1, max_length=64)
    source_key: str = Field(min_length=1, max_length=64)
    from_account: str = Field(min_length=1, max_length=64)
    broker_server: str | None = None


@router.post("/api/ledger/nonce", summary="申请激活一次性挑战")
async def api_issue_nonce(
    data: NonceIn,
    db: AsyncSession = Depends(get_db),
    user: User = Depends(get_current_user),
):
    n = await issue_nonce(
        db, user_id=user.id, order_id=data.order_id, source_key=data.source_key,
        from_account=data.from_account, broker_server=data.broker_server,
    )
    await db.commit()
    return {"nonce": n.nonce, "expires_at": n.expires_at.isoformat()}


# ---------- 激活 ----------

class ActivateIn(BaseModel):
    activation_id: str = Field(min_length=1, max_length=96)
    nonce: str = Field(min_length=1, max_length=96)
    from_account: str = Field(min_length=1, max_length=64)
    broker_server: str | None = None
    # 服务端签名的订单凭据：金额/受益人/用户/信号源都在这里，客户端不可篡改
    credential: dict
    credential_sig: str = Field(min_length=32, max_length=128)


@router.post("/api/ledger/activate", summary="激活上报（原子结算）")
async def api_activate(
    data: ActivateIn,
    db: AsyncSession = Depends(get_db),
    user: User = Depends(get_current_user),
):
    # 1) 校验订单凭据签名（fail-closed：无有效签发方签名一律拒绝）
    if not _verify_credential(data.credential, data.credential_sig):
        raise HTTPException(403, "invalid order credential signature")
    try:
        c = parse_credential(data.credential)
        cred = OrderCredential(
            order_id=c["order_id"],
            user_id=uuid.UUID(c["user_id"]),
            source_key=c["source_key"],
            paid_usdt=c["paid_usdt"],
            cashback_usdt=c["cashback_usdt"],
            agent_user_id=uuid.UUID(c["agent_user_id"]) if c["agent_user_id"] else None,
            provider_user_id=uuid.UUID(c["provider_user_id"]) if c["provider_user_id"] else None,
        )
    except (KeyError, ValueError, TypeError):
        raise HTTPException(400, "malformed or expired credential")
    if cred.user_id != user.id:
        raise HTTPException(403, "credential user mismatch")

    # 2) 消费 nonce（一次性 + 字段匹配）
    ok = await consume_nonce(
        db, nonce=data.nonce, user_id=user.id, order_id=cred.order_id,
        source_key=cred.source_key, from_account=data.from_account,
    )
    await db.commit()
    if not ok:
        raise HTTPException(403, "invalid or replayed nonce")

    # 3) 原子结算
    try:
        result = await activate(
            db, cred=cred, activation_id=data.activation_id,
            from_account=data.from_account, broker_server=data.broker_server,
            jwt_user_id=user.id, nonce=data.nonce,
        )
        await db.commit()
    except DuplicateActivation:
        await db.rollback()
        # 并发重复：返回已有结果
        existing = await db.scalar(
            select(SettlementRecord).where(SettlementRecord.order_id == cred.order_id)
        )
        if existing is None:
            raise HTTPException(409, "concurrent activation, retry")
        return {"created": False, "settlement": _rec_out(existing)}
    except PermissionError as e:
        await db.rollback()
        raise HTTPException(403, str(e))

    return {"created": result.created, "settlement": _rec_out(result.settlement)}


def _rec_out(rec) -> dict:
    return {
        "order_id": rec.order_id,
        "config_version": rec.config_version,
        "paid_usdt": str(rec.paid_usdt),
        "cashback_usdt": str(rec.cashback_usdt),
        "settlement_base_usdt": str(rec.settlement_base_usdt),
        "agent_amount_usdt": str(rec.agent_amount_usdt),
        "provider_amount_usdt": str(rec.provider_amount_usdt),
        "platform_amount_usdt": str(rec.platform_amount_usdt),
        "status": rec.status,
    }


# ---------- 钱包 ----------

@router.get("/api/ledger/wallet", summary="我的钱包")
async def api_wallet(
    db: AsyncSession = Depends(get_db),
    user: User = Depends(get_current_user),
):
    w = await db.get(Wallet, user.id)
    ledgers = []
    if w is not None:
        rows = (await db.scalars(
            select(WalletLedger).where(WalletLedger.user_id == user.id)
            .order_by(WalletLedger.created_at.desc()).limit(50)
        )).all()
        ledgers = [{
            "direction": l.direction, "amount_usdt": str(l.amount_usdt),
            "business_type": l.business_type, "order_id": l.order_id,
            "created_at": l.created_at.isoformat() if l.created_at else None,
        } for l in rows]
    return {
        "available_usdt": str(w.available_usdt) if w else "0",
        "frozen_usdt": str(w.frozen_usdt) if w else "0",
        "debt_usdt": str(w.debt_usdt) if w else "0",
        "lifetime_earned_usdt": str(w.lifetime_earned_usdt) if w else "0",
        "lifetime_withdrawn_usdt": str(w.lifetime_withdrawn_usdt) if w else "0",
        "ledger": ledgers,
    }


# ---------- 持仓上报 ----------

class PositionIn(BaseModel):
    mapping_id: str = Field(min_length=1, max_length=96)
    source_key: str = Field(min_length=1, max_length=64)
    from_account: str = Field(min_length=1, max_length=64)
    broker_server: str | None = None
    subscription_id: str | None = None
    seq: int = Field(ge=0)
    position_count: int = Field(ge=0)
    position_volume: float = Field(ge=0)
    connection_status: str = Field(default="online", pattern="^(online|offline|unknown)$")
    snapshot_at: datetime


@router.post("/api/positions/report", summary="上报持仓快照")
async def api_report_position(
    data: PositionIn,
    db: AsyncSession = Depends(get_db),
    user: User = Depends(get_current_user),
):
    snap, created = await record_snapshot(
        db, user_id=user.id, mapping_id=data.mapping_id, source_key=data.source_key,
        from_account=data.from_account, broker_server=data.broker_server,
        seq=data.seq, position_count=data.position_count,
        position_volume=data.position_volume, connection_status=data.connection_status,
        snapshot_at=data.snapshot_at, subscription_id=data.subscription_id,
    )
    await db.commit()
    verdict = judge_snapshot(snap, now=utcnow())
    return {"accepted": created, "seq": snap.seq, "verdict": verdict.as_dict()}


@router.get("/api/positions/verdict", summary="查询平仓保护判定")
async def api_position_verdict(
    mapping_id: str,
    db: AsyncSession = Depends(get_db),
    user: User = Depends(get_current_user),
):
    snap = await latest_snapshot(db, mapping_id)
    verdict = judge_snapshot(snap, now=utcnow())
    return verdict.as_dict()
