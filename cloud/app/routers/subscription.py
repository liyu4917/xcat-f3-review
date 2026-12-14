import math
from decimal import Decimal
from uuid import UUID

from sqlalchemy.exc import IntegrityError

from fastapi import APIRouter, Depends, HTTPException, Response
from sqlalchemy import select
from starlette.concurrency import run_in_threadpool
from sqlalchemy.orm import selectinload
from sqlalchemy.ext.asyncio import AsyncSession

from ..config import settings
from ..database import get_db
from ..models import Order, PaymentIntent, Plan, Subscription, User, utcnow
from ..services.hd_address_derivation import AddressDerivationError
from ..services.payment_intents import (
    AddressIndexExhaustedError,
    FreePlanPaymentError,
    PaymentPreflightError,
    PendingOrderExistsError,
    PlanUnavailableError,
    build_payment_preflight,
    create_order_and_payment_intent,
)
from ..order_numbers import generate_order_no
from ..schemas import OrderCreate, OrderOut, OrderPaymentOut, PlanOut, SubscriptionOut
from .auth import get_current_user

router = APIRouter(prefix="/api", tags=["订阅"])


def order_out(o: Order) -> OrderOut:
    return OrderOut(
        id=o.id,
        order_no=o.order_no,
        order_type=o.order_type,
        plan_id=o.plan_id,
        plan_name=getattr(o, "_plan_name", None) or (o.plan.name if o.plan else ""),
        price_usdt=float(o.price_usdt),
        status=o.status,
        note=o.note,
        created_at=o.created_at,
        paid_at=o.paid_at,
    )


def subscription_out(s: Subscription) -> SubscriptionOut:
    now = utcnow()
    seconds = (s.expires_at - now).total_seconds()
    remaining = max(0, math.ceil(seconds / 86400))  # 向上取整，显示更友好
    status = "active" if s.expires_at > now else "expired"
    return SubscriptionOut(
        plan_name=s.plan.name if s.plan else "",
        started_at=s.starts_at,
        expires_at=s.expires_at,
        status=status,
        days_remaining=remaining,
    )


@router.get("/plans", response_model=list[PlanOut], summary="查看套餐列表（公开）")
async def list_plans(db: AsyncSession = Depends(get_db)):
    plans = await db.scalars(
        select(Plan).where(Plan.is_listed.is_(True)).order_by(Plan.duration_days, Plan.id)
    )
    return list(plans)


@router.post("/orders", response_model=OrderOut, status_code=201, summary="创建订单")
async def create_order(
    data: OrderCreate,
    user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    # 先在数据库写事务之外完成 RPC 资产校验和链头读取。
    try:
        preflight = await run_in_threadpool(build_payment_preflight, settings)
    except PaymentPreflightError:
        raise HTTPException(
            status_code=503,
            detail="支付服务暂不可用，请稍后重试",
        )

    # get_current_user 已执行 SELECT 并开启了只读事务；先结束它，
    # 再以单一新事务原子创建 Order + PaymentIntent + address cursor。
    user_id = user.id
    await db.commit()
    try:
        async with db.begin():
            order, _intent = await create_order_and_payment_intent(
                db,
                user_id=user_id,
                plan_id=data.plan_id,
                preflight=preflight,
            )
    except PlanUnavailableError:
        raise HTTPException(status_code=404, detail="套餐不存在或已下架")
    except PendingOrderExistsError:
        raise HTTPException(
            status_code=409,
            detail="该套餐已有待支付订单，请先完成或处理原订单",
        )
    except FreePlanPaymentError:
        raise HTTPException(
            status_code=422,
            detail="该套餐不能创建链上支付订单",
        )
    except (AddressIndexExhaustedError, AddressDerivationError):
        raise HTTPException(
            status_code=503,
            detail="收款地址暂时无法分配，请稍后重试",
        )
    except IntegrityError:
        await db.rollback()
        raise HTTPException(
            status_code=409,
            detail="订单创建冲突，请刷新后重试",
        )

    return order_out(order)

@router.get("/orders/my", response_model=list[OrderOut], summary="我的订单")
async def my_orders(
    user: User = Depends(get_current_user), db: AsyncSession = Depends(get_db)
):
    orders = await db.scalars(
        select(Order).options(selectinload(Order.plan)).where(Order.user_id == user.id).order_by(Order.created_at.desc(), Order.id.desc())
    )
    return [order_out(o) for o in orders]


@router.get(
    "/orders/{order_id}/payment",
    response_model=OrderPaymentOut,
    summary="查询订单专属支付信息",
)
async def order_payment_details(
    order_id: UUID,
    response: Response,
    user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    # Payment address and payment state are user-specific; never let an intermediary cache them.
    response.headers["Cache-Control"] = "private, no-store"
    response.headers["Pragma"] = "no-cache"
    response.headers["Vary"] = "Authorization"
    # 先按订单所有者过滤；其他用户与不存在的订单统一返回 404。
    order = await db.scalar(
        select(Order).where(
            Order.id == order_id,
            Order.user_id == user.id,
        )
    )
    if order is None:
        raise HTTPException(status_code=404, detail={"code": "order_not_found"})

    intent = await db.scalar(
        select(PaymentIntent).where(
            PaymentIntent.order_id == order.id,
            PaymentIntent.user_id == user.id,
        )
    )
    if intent is None:
        # 历史 pending 订单不会在查询时临时派生地址。
        raise HTTPException(
            status_code=409,
            detail={"code": "payment_intent_not_ready"},
        )

    amount = Decimal(intent.expected_amount_atomic).scaleb(-intent.token_decimals)
    network_name = (
        "BNB Smart Chain Mainnet"
        if intent.chain_id == 56
        else f"Chain ID {intent.chain_id}"
    )
    return OrderPaymentOut(
        order_id=order.id,
        order_no=order.order_no,
        intent_id=intent.id,
        receive_address=intent.receive_address,
        chain_id=intent.chain_id,
        network_name=network_name,
        token_symbol=intent.token_symbol,
        token_contract=intent.token_contract,
        token_decimals=intent.token_decimals,
        expected_amount_atomic=format(Decimal(intent.expected_amount_atomic), "f"),
        expected_amount=format(amount, ".2f"),
        expires_at=intent.expires_at,
        payment_status=intent.status,
        required_confirmations=intent.required_confirmations,
        current_confirmations=intent.current_confirmations,
    )


@router.get("/payment-info", include_in_schema=False, summary="旧公共收款接口（已退役）")
async def legacy_payment_info():
    # Never disclose the former shared receiving address, even during migration.
    raise HTTPException(status_code=410, detail="旧公共收款接口已退役，请仅使用订单专属支付信息")


@router.get("/subscription/my", response_model=SubscriptionOut, summary="我的订阅状态")
async def my_subscription(
    user: User = Depends(get_current_user), db: AsyncSession = Depends(get_db)
):
    sub = await db.scalar(
        select(Subscription)
        .where(Subscription.user_id == user.id)
        .order_by(Subscription.expires_at.desc(), Subscription.created_at.desc())
        .limit(1)
    )
    if sub is None:
        raise HTTPException(status_code=404, detail="暂无订阅，请先购买套餐")
    return subscription_out(sub)
