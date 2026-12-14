from datetime import timedelta
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query, Request
from sqlalchemy import func, or_, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import selectinload
from sqlalchemy.ext.asyncio import AsyncSession

from ..database import get_db
from ..models import AdminAction, AdminUser, Order, Plan, Subscription, User, utcnow
from ..order_numbers import generate_order_no
from ..schemas import (
    AdminActionOut,
    AdminOrderOut,
    AdminUserDetail,
    GrantRequest,
    PlanCreateRequest,
    PlanOut,
    PlanUpdateRequest,
    StatsOut,
    SubscriptionOut,
)
from .admin_auth import ADMIN_ROUTE_ROLE_POLICY, require_roles
from .subscription import subscription_out

router = APIRouter(prefix="/api/admin", tags=["管理后台"])

LIST_LIMIT = 200


def _is_uuid(value: str) -> bool:
    try:
        UUID(value)
        return True
    except (TypeError, ValueError):
        return False


async def audit(
    db: AsyncSession,
    admin: AdminUser,
    action: str,
    target: str,
    detail: str,
    request: Request,
):
    """Write an audit event using the 009 admin_actions contract."""
    ip = request.client.host if request.client else None
    db.add(
        AdminAction(
            admin_id=admin.id,
            action_type=action[:32],
            target_type="user",
            target_id=UUID(target) if _is_uuid(target) else None,
            payload={"target": target, "detail": detail},
            ip_address=ip,
        )
    )


@router.get("/plans", response_model=list[PlanOut], summary="管理套餐列表")
async def admin_list_plans(
    admin: AdminUser = Depends(require_roles(*ADMIN_ROUTE_ROLE_POLICY["manage_plans"])),
    db: AsyncSession = Depends(get_db),
):
    rows = await db.scalars(select(Plan).order_by(Plan.id))
    return list(rows)


@router.post("/plans", response_model=PlanOut, status_code=201, summary="创建套餐")
async def admin_create_plan(
    data: PlanCreateRequest,
    request: Request,
    admin: AdminUser = Depends(require_roles(*ADMIN_ROUTE_ROLE_POLICY["manage_plans"])),
    db: AsyncSession = Depends(get_db),
):
    existing = await db.scalar(select(Plan.id).where(Plan.code == data.code))
    if existing is not None:
        raise HTTPException(status_code=409, detail="套餐代码已存在")
    plan = Plan(**data.model_dump())
    db.add(plan)
    try:
        await db.flush()
        db.add(AdminAction(
            admin_id=admin.id,
            action_type="plan_create",
            target_type="plan",
            payload={"plan_id": plan.id, "code": plan.code, "is_listed": plan.is_listed},
            ip_address=request.client.host if request.client else None,
        ))
        await db.commit()
    except IntegrityError:
        await db.rollback()
        raise HTTPException(status_code=409, detail="套餐代码已存在或套餐数据不符合数据库约束")
    await db.refresh(plan)
    return plan


@router.patch("/plans/{plan_id}", response_model=PlanOut, summary="修改套餐")
async def admin_update_plan(
    plan_id: int,
    data: PlanUpdateRequest,
    request: Request,
    admin: AdminUser = Depends(require_roles(*ADMIN_ROUTE_ROLE_POLICY["manage_plans"])),
    db: AsyncSession = Depends(get_db),
):
    plan = await db.get(Plan, plan_id)
    if plan is None:
        raise HTTPException(status_code=404, detail="套餐不存在")
    changes = data.model_dump(exclude_unset=True)
    for key, value in changes.items():
        setattr(plan, key, value)
    db.add(AdminAction(
        admin_id=admin.id,
        action_type="plan_update",
        target_type="plan",
        payload={"plan_id": plan.id, "changed_fields": sorted(changes)},
        ip_address=request.client.host if request.client else None,
    ))
    try:
        await db.commit()
    except IntegrityError:
        await db.rollback()
        raise HTTPException(status_code=400, detail="套餐数据不符合数据库约束")
    await db.refresh(plan)
    return plan


@router.get("/stats", response_model=StatsOut, summary="概览统计")
async def stats(
    admin: AdminUser = Depends(require_roles(*ADMIN_ROUTE_ROLE_POLICY["stats"])),
    db: AsyncSession = Depends(get_db),
):
    total_users = await db.scalar(select(func.count(User.id)))
    total_orders = await db.scalar(select(func.count(Order.id)))
    paid_orders = await db.scalar(
        select(func.count(Order.id)).where(Order.status == "paid")
    )
    revenue = await db.scalar(
        select(func.coalesce(func.sum(Order.price_usdt), 0.0)).where(Order.status == "paid")
    )
    now = utcnow()
    active_subs = await db.scalar(
        select(func.count(Subscription.id)).where(Subscription.expires_at > now)
    )
    return StatsOut(
        total_users=total_users or 0,
        total_orders=total_orders or 0,
        paid_orders=paid_orders or 0,
        active_subscriptions=active_subs or 0,
        revenue_usdt=round(float(revenue or 0.0), 2),
    )


@router.get("/users", response_model=list[AdminUserDetail], summary="用户列表（含订阅状态）")
async def list_users(
    keyword: str = Query(default="", max_length=50),
    admin: AdminUser = Depends(require_roles(*ADMIN_ROUTE_ROLE_POLICY["users"])),
    db: AsyncSession = Depends(get_db),
):
    stmt = select(User).order_by(User.id)
    if keyword:
        like = f"%{keyword}%"
        stmt = stmt.where(or_(User.email.ilike(like), User.nickname.ilike(like)))
    users = list(await db.scalars(stmt.limit(LIST_LIMIT)))
    if not users:
        return []

    subs = await db.scalars(
        select(Subscription).options(selectinload(Subscription.plan)).where(Subscription.user_id.in_([u.id for u in users]))
    )
    sub_map = {s.user_id: s for s in subs}
    now = utcnow()

    out = []
    for u in users:
        s = sub_map.get(u.id)
        row = AdminUserDetail(
            id=u.id,
            email=u.email,
            nickname=u.nickname or "",
            is_admin=False,
            is_active=(u.status == "active"),
            created_at=u.created_at,
        )
        if s is not None:
            seconds = (s.expires_at - now).total_seconds()
            row.sub_status = "active" if seconds > 0 else "expired"
            row.sub_plan_name = s.plan.name if s.plan else ""
            row.sub_expires_at = s.expires_at
            row.days_remaining = max(0, -(-int(seconds) // 86400)) if seconds > 0 else 0
        out.append(row)
    return out


@router.get("/orders", response_model=list[AdminOrderOut], summary="订单列表")
async def list_orders(
    status: str = Query(default="", max_length=20),
    admin: AdminUser = Depends(require_roles(*ADMIN_ROUTE_ROLE_POLICY["orders"])),
    db: AsyncSession = Depends(get_db),
):
    stmt = (
        select(Order, User.email)
        .options(selectinload(Order.plan))
        .join(User, User.id == Order.user_id)
        .order_by(Order.id.desc())
        .limit(LIST_LIMIT)
    )
    if status:
        stmt = stmt.where(Order.status == status)
    rows = await db.execute(stmt)
    return [
        AdminOrderOut(
            id=o.id,
            order_no=o.order_no,
            order_type=o.order_type,
            user_email=email,
            plan_name=o.plan.name if o.plan else ("信号订阅" if o.order_type == "signal" else ""),
            price_usdt=float(o.price_usdt),
            status=o.status,
            note=o.note or "",
            created_at=o.created_at,
            paid_at=o.paid_at,
        )
        for o, email in rows
    ]


@router.get("/audit-logs", response_model=list[AdminActionOut], summary="操作审计日志")
async def audit_logs(
    admin: AdminUser = Depends(require_roles(*ADMIN_ROUTE_ROLE_POLICY["audit_logs"])),
    db: AsyncSession = Depends(get_db),
):
    logs = await db.scalars(
        select(AdminAction).order_by(AdminAction.created_at.desc()).limit(100)
    )
    return list(logs)


@router.post("/grant", response_model=SubscriptionOut, summary="人工开通/续费订阅")
async def grant_subscription(
    data: GrantRequest,
    request: Request,
    admin: AdminUser = Depends(require_roles(*ADMIN_ROUTE_ROLE_POLICY["grant_subscription"])),
    db: AsyncSession = Depends(get_db),
):
    user = await db.scalar(select(User).where(User.email == str(data.email).lower()))
    if user is None:
        raise HTTPException(status_code=404, detail="用户不存在")
    plan = await db.get(Plan, data.plan_id)
    if plan is None or not plan.is_listed:
        raise HTTPException(status_code=404, detail="套餐不存在或已下架")

    now = utcnow()
    sub = await db.scalar(
        select(Subscription)
        .where(Subscription.user_id == user.id)
        .order_by(Subscription.expires_at.desc())
    )
    if sub is None:
        sub = Subscription(
            user_id=user.id,
            plan_id=plan.id,
            starts_at=now,
            expires_at=now + timedelta(days=plan.duration_days),
            status="active",
            plan=plan,
        )
        db.add(sub)
    else:
        base = sub.expires_at if sub.expires_at > now else now
        sub.plan_id = plan.id
        sub.plan = plan
        sub.expires_at = base + timedelta(days=plan.duration_days)
        sub.status = "active"

    order = Order(
        order_no=generate_order_no("A", now),
        user_id=user.id,
        order_type="plan",
        plan_id=plan.id,
        price_usdt=plan.price_usdt,
        status="paid",
        paid_at=now,
        note=data.note or f"管理员 {admin.username} 人工开通",
    )
    db.add(order)
    await audit(
        db, admin, "grant_subscription", str(user.id),
        f"套餐={plan.name} 时长={plan.duration_days}天 备注={data.note}", request
    )
    await db.commit()
    await db.refresh(sub)
    return subscription_out(sub)
