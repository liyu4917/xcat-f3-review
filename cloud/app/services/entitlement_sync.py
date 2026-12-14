# -*- coding: utf-8 -*-
"""第四刀：支付成功 → 门禁权益（SignalEntitlement）同步。

背景：支付结算 worker（payment_settlement）只写 subscriptions 表，而跟单门禁
（decide_access）读的是 signal_entitlements 表。本服务在订单 paid 后，把权益
同步到门禁表，真正打通"支付成功 → 开启跟单"。

幂等与安全：
- 每笔 paid 订单最多同步一次（靠 SignalEntitlement.source_order_id + 唯一约束）。
- source_key / max_followers 来自订单 note（下单时服务端写入的可信上下文），
  不采信客户端。
- 续费：若该用户×信号源已有 active 权益，取更晚的 expires_at 延长，
  max_followers 取较大值；不缩短用户已有权益。
- 容量上限由 SIGNAL 侧门禁控制；这里只按套餐写入，不超额放行。
"""
from __future__ import annotations

import json
import uuid
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal

from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from ..models import Order, SignalEntitlement, Subscription, utcnow


@dataclass(frozen=True)
class SyncResult:
    order_no: str
    action: str  # synced | already | skipped_not_paid | skipped_no_source | skipped_no_subscription
    source_key: str | None = None


def _order_context(order: Order) -> dict:
    try:
        ctx = json.loads(order.note or "{}")
        return ctx if isinstance(ctx, dict) else {}
    except (ValueError, TypeError):
        return {}


async def sync_paid_order_entitlement(
    db: AsyncSession, *, order_no: str,
) -> SyncResult:
    """把单个已支付订单同步成门禁权益。调用方负责 commit。"""
    order = await db.scalar(select(Order).where(Order.order_no == order_no))
    if order is None:
        return SyncResult(order_no, "skipped_not_paid")
    if order.status != "paid":
        return SyncResult(order_no, "skipped_not_paid")

    ctx = _order_context(order)
    source_key = str(ctx.get("source_key") or "").strip()
    if not source_key:
        return SyncResult(order_no, "skipped_no_source")

    # 找结算 worker 写入的有效订阅，取最晚到期时间作为权益期限。
    subs = (await db.scalars(
        select(Subscription).where(
            Subscription.source_order_id == order.id,
            Subscription.status == "active",
        )
    )).all()
    if not subs:
        return SyncResult(order_no, "skipped_no_subscription", source_key)
    expires_at = max(s.expires_at for s in subs)
    starts_at = min(s.starts_at for s in subs)

    # 幂等：本订单是否已同步过。
    already = await db.scalar(
        select(SignalEntitlement).where(SignalEntitlement.source_order_id == order.id)
    )
    if already is not None:
        return SyncResult(order_no, "already", source_key)

    max_followers = int(ctx.get("accounts") or 1)
    existing = await db.scalar(
        select(SignalEntitlement).where(
            SignalEntitlement.user_id == order.user_id,
            SignalEntitlement.source_key == source_key,
        )
    )
    if existing is not None:
        # 续费：只延长、只放大，不缩短用户已有权益。
        changed = False
        if expires_at > existing.expires_at:
            existing.expires_at = expires_at
            changed = True
        if max_followers > existing.max_followers:
            existing.max_followers = max_followers
            changed = True
        if existing.status != "active":
            existing.status = "active"
            changed = True
        if changed:
            existing.source_order_id = order.id
            existing.updated_at = utcnow()
        return SyncResult(order_no, "synced" if changed else "already", source_key)

    ent = SignalEntitlement(
        id=uuid.uuid4(),
        user_id=order.user_id,
        source_key=source_key,
        max_followers=max_followers,
        status="active",
        grant_source="payment",
        starts_at=starts_at,
        expires_at=expires_at,
        source_order_id=order.id,
        note=f"paid order {order.order_no}",
    )
    db.add(ent)
    try:
        await db.flush()
    except IntegrityError:
        await db.rollback()
        return SyncResult(order_no, "already", source_key)
    return SyncResult(order_no, "synced", source_key)


async def sync_all_paid_orders(db: AsyncSession, *, limit: int = 100) -> list[SyncResult]:
    """批量同步所有 paid 但尚无门禁权益的订单（后台循环调用）。"""
    rows = (await db.execute(
        select(Order.order_no).where(Order.status == "paid").order_by(Order.created_at).limit(limit)
    )).scalars().all()
    results = []
    for order_no in rows:
        results.append(await sync_paid_order_entitlement(db, order_no=order_no))
    return results
