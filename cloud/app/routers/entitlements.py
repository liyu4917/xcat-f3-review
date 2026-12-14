# -*- coding: utf-8 -*-
"""第三刀：用户×信号源订阅权益 API

会员端：
- GET  /api/entitlements/my            我的信号源订阅列表
- GET  /api/entitlements/check/{key}   我对某信号源的门禁状态（自检）

管理端（沿用管理后台角色策略）：
- GET  /api/admin/entitlements         权益列表
- POST /api/admin/entitlements/grant   发放/续费权益（支付未接前的测试入口）
- POST /api/admin/entitlements/revoke  撤销权益（退款/风控）

信号源容量：默认按"跟单账号数"计数（max_followers 之和）；容量上限由
settings.SIGNAL_SOURCE_MAX_ACCOUNTS 配置（NULL=无限制），单个 source_key 生效。
"""
from __future__ import annotations

from datetime import timedelta

from fastapi import APIRouter, Depends, HTTPException, Request
from sqlalchemy import func, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from ..config import settings
from ..database import get_db
from ..models import SignalEntitlement, User, utcnow
from ..schemas import (
    AccessCheckOut,
    EntitlementGrantRequest,
    EntitlementOut,
)
from ..services.entitlements import (
    _as_utc,
    decide_access,
    entitlement_out,
)
from .admin_auth import ADMIN_ROUTE_ROLE_POLICY, require_roles
from .auth import get_current_user

router = APIRouter(tags=["订阅权益"])


# ---------- 会员端 ----------

@router.get(
    "/api/entitlements/my",
    response_model=list[EntitlementOut],
    summary="我的信号源订阅",
)
async def my_entitlements(
    user=Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    rows = await db.scalars(
        select(SignalEntitlement)
        .where(SignalEntitlement.user_id == user.id)
        .order_by(SignalEntitlement.expires_at.desc())
    )
    now = utcnow()
    return [EntitlementOut(**entitlement_out(e, now)) for e in rows]


@router.get(
    "/api/entitlements/check/{source_key}",
    response_model=AccessCheckOut,
    summary="我对某信号源的门禁状态",
)
async def check_my_access(
    source_key: str,
    user=Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    decision = await decide_access(db, user.id, source_key.strip())
    return AccessCheckOut(source_key=source_key.strip(), **decision.as_dict())


# ---------- 管理端 ----------

async def _source_used_accounts(db: AsyncSession, source_key: str) -> int:
    """该信号源当前有效权益占用的跟单账号数（默认按账号计数）。"""
    # SQLite 存的是 naive UTC 字符串，比较用 naive；PG 用 aware。
    cmp_now = utcnow() if settings.DATABASE_URL.startswith("postgresql") else utcnow().replace(tzinfo=None)
    total = await db.scalar(
        select(func.coalesce(func.sum(SignalEntitlement.max_followers), 0)).where(
            SignalEntitlement.source_key == source_key,
            SignalEntitlement.status == "active",
            SignalEntitlement.expires_at > cmp_now,
        )
    )
    return int(total or 0)


@router.get(
    "/api/admin/entitlements",
    response_model=list[EntitlementOut],
    summary="权益列表",
)
async def list_entitlements(
    source_key: str | None = None,
    admin=Depends(require_roles(*ADMIN_ROUTE_ROLE_POLICY["grant_subscription"])),
    db: AsyncSession = Depends(get_db),
):
    stmt = select(SignalEntitlement)
    if source_key:
        stmt = stmt.where(SignalEntitlement.source_key == source_key.strip())
    stmt = stmt.order_by(SignalEntitlement.expires_at.desc())
    rows = await db.scalars(stmt)
    now = utcnow()
    return [EntitlementOut(**entitlement_out(e, now)) for e in rows]


@router.post(
    "/api/admin/entitlements/grant",
    response_model=EntitlementOut,
    summary="发放/续费信号源权益",
)
async def grant_entitlement(
    data: EntitlementGrantRequest,
    request: Request,
    admin=Depends(require_roles(*ADMIN_ROUTE_ROLE_POLICY["grant_subscription"])),
    db: AsyncSession = Depends(get_db),
):
    user = await db.scalar(select(User).where(User.email == str(data.email).lower()))
    if user is None:
        raise HTTPException(status_code=404, detail="用户不存在")
    source_key = data.source_key.strip()
    now = utcnow()

    # 容量校验：新增账号数不得超过信号源上限（NULL=无限制）
    cap = settings.SIGNAL_SOURCE_MAX_ACCOUNTS
    existing = await db.scalar(
        select(SignalEntitlement).where(
            SignalEntitlement.user_id == user.id,
            SignalEntitlement.source_key == source_key,
        )
    )
    add_accounts = data.max_followers - (existing.max_followers if existing else 0)
    # 容量按"当前仍有效"的权益计；已过期但 status 仍是 active 的要从占用里排除。
    existing_active = bool(
        existing and existing.status == "active" and _as_utc(existing.expires_at) > _as_utc(now)
    )
    if cap is not None and add_accounts > 0:
        used = await _source_used_accounts(db, source_key)
        if used + add_accounts > cap:
            raise HTTPException(
                status_code=409,
                detail=f"该信号源名额已满（上限 {cap} 个账号，已用 {used}）",
            )

    if existing is None:
        ent = SignalEntitlement(
            user_id=user.id,
            source_key=source_key,
            max_followers=data.max_followers,
            status="active",
            grant_source=data.grant_source,
            starts_at=now,
            expires_at=now + timedelta(days=data.duration_days),
            source_order_id=data.source_order_id,
            note=data.note or f"管理员 {admin.username} 发放",
        )
        db.add(ent)
    else:
        base = (
            existing.expires_at
            if (data.extend_from_expiry and _as_utc(existing.expires_at) > _as_utc(now))
            else now
        )
        existing.max_followers = data.max_followers
        existing.status = "active"
        existing.grant_source = data.grant_source
        existing.starts_at = now
        existing.expires_at = base + timedelta(days=data.duration_days)
        existing.source_order_id = data.source_order_id or existing.source_order_id
        existing.note = data.note or existing.note
        existing.updated_at = now
        ent = existing

    from ..models import AdminAction
    db.add(AdminAction(
        admin_id=admin.id,
        action_type="grant_entitlement",
        target_type="user",
        target_id=user.id,
        payload={
            "source_key": source_key,
            "max_followers": data.max_followers,
            "duration_days": data.duration_days,
            "grant_source": data.grant_source,
        },
        ip_address=request.client.host if request.client else None,
    ))
    try:
        await db.commit()
    except IntegrityError:
        await db.rollback()
        raise HTTPException(status_code=409, detail="权益写入冲突，请重试")
    await db.refresh(ent)
    return EntitlementOut(**entitlement_out(ent, now))


@router.post(
    "/api/admin/entitlements/revoke",
    response_model=EntitlementOut,
    summary="撤销信号源权益",
)
async def revoke_entitlement(
    email: str,
    source_key: str,
    request: Request,
    admin=Depends(require_roles(*ADMIN_ROUTE_ROLE_POLICY["grant_subscription"])),
    db: AsyncSession = Depends(get_db),
):
    user = await db.scalar(select(User).where(User.email == email.lower()))
    if user is None:
        raise HTTPException(status_code=404, detail="用户不存在")
    ent = await db.scalar(
        select(SignalEntitlement).where(
            SignalEntitlement.user_id == user.id,
            SignalEntitlement.source_key == source_key.strip(),
        )
    )
    if ent is None:
        raise HTTPException(status_code=404, detail="该用户无此信号源权益")
    ent.status = "revoked"
    ent.updated_at = utcnow()
    from ..models import AdminAction
    db.add(AdminAction(
        admin_id=admin.id,
        action_type="revoke_entitlement",
        target_type="user",
        target_id=user.id,
        payload={"source_key": source_key.strip()},
        ip_address=request.client.host if request.client else None,
    ))
    await db.commit()
    await db.refresh(ent)
    return EntitlementOut(**entitlement_out(ent))
