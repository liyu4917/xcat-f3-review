# -*- coding: utf-8 -*-
"""第四刀：用户支付订单 service（下单 / 状态 / 凭据签发）。

安全不变式：
- 下单金额来自服务端套餐定价，不采信客户端直传的 amount。
- 凭据只在订单 status=paid 且属于当前用户时签发；金额/用户/信号源全部服务端读取。
- 配置未齐（RPC/xpub/TTL/确认数缺失）→ fail-closed，不落假订单、不发权益。
- 私钥/助记词/xprv 绝不出现在本模块；xpub 只用来派生收款地址。
"""
from __future__ import annotations

import json
import uuid
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal

from sqlalchemy import select, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from ..config import settings
from ..models import AgentProfile, Order, PaymentIntent, Plan, User, utcnow
from ..routers.site import DEFAULT_PLANS
from .payment_credential import CredentialBuildInput
from .payment_intents import (
    AddressIndexExhaustedError,
    FreePlanPaymentError,
    PaymentPreflightError,
    PendingOrderExistsError,
    PlanUnavailableError,
    PaymentPreflight,
    create_order_and_payment_intent,
)


class OrderQuoteError(RuntimeError):
    def __init__(self, code: str):
        super().__init__(code)
        self.code = code


class PaymentOrderError(RuntimeError):
    def __init__(self, code: str):
        super().__init__(code)
        self.code = code


def quote_amount(*, plan_code: str, accounts: int, months: int) -> Decimal:
    """服务端算价：单价 × 账号数 × 月数。免费档返回 0（不可走支付）。"""
    plan = next((p for p in DEFAULT_PLANS if p["code"] == plan_code), None)
    if plan is None:
        raise OrderQuoteError("plan_code_invalid")
    if isinstance(accounts, bool) or not isinstance(accounts, int) or accounts < 1:
        raise OrderQuoteError("accounts_invalid")
    if isinstance(months, bool) or not isinstance(months, int) or months < 1:
        raise OrderQuoteError("months_invalid")
    if plan.get("free"):
        return Decimal("0.00")
    unit = Decimal(str(plan["price"]))
    amount = unit * accounts * months
    return amount.quantize(Decimal("0.01"))


def _plan_code_for(plan_code: str, accounts: int, months: int) -> str:
    return f"{plan_code}:a{accounts}m{months}"


async def _ensure_plan(
    db: AsyncSession, *, plan_code: str, accounts: int, months: int, amount: Decimal,
) -> Plan:
    """确保 plans 表有一条与本次报价匹配的可售套餐（复用底座的 plan 快照机制）。"""
    code = _plan_code_for(plan_code, accounts, months)
    plan = await db.scalar(select(Plan).where(Plan.code == code))
    if plan is None:
        plan = Plan(
            code=code,
            name=f"{plan_code} · {accounts}账号 · {months}月",
            price_usdt=amount,
            quota_accounts=accounts,
            quota_sources=1,
            quota_devices=accounts,
            duration_days=months * 30,
            is_listed=True,
        )
        db.add(plan)
        try:
            await db.flush()
        except IntegrityError:
            await db.rollback()
            plan = await db.scalar(select(Plan).where(Plan.code == code))
            if plan is None:
                raise PaymentOrderError("plan_create_conflict") from None
    elif not plan.is_listed:
        raise PaymentOrderError("plan_not_listed")
    return plan


@dataclass(frozen=True)
class NewPaymentOrder:
    order_no: str
    receive_address: str
    amount: Decimal
    chain_id: int
    token_symbol: str
    token_contract: str
    token_decimals: int
    expires_at: datetime
    required_confirmations: int
    status: str = "created"


async def create_payment_order(
    db: AsyncSession,
    *,
    user_id: uuid.UUID,
    source_key: str,
    plan_code: str,
    accounts: int,
    months: int,
    preflight: PaymentPreflight,
) -> NewPaymentOrder:
    """真实下单：算价 → 建/取 plan → 调底座原子创建订单+收款意图。

    调用方负责事务提交；本函数不 commit。RPC 预检已在 preflight 里完成。
    """
    amount = quote_amount(plan_code=plan_code, accounts=accounts, months=months)
    if amount <= 0:
        raise FreePlanPaymentError("free_plan_not_payable")
    plan = await _ensure_plan(
        db, plan_code=plan_code, accounts=accounts, months=months, amount=amount,
    )
    order, intent = await create_order_and_payment_intent(
        db, user_id=user_id, plan_id=plan.id, preflight=preflight,
    )
    # 把客服/运营需要的下单上下文写进 note（JSON），不参与金额计算。
    ctx = {"source_key": source_key, "accounts": accounts, "months": months, "plan_code": plan_code}
    await db.execute(
        text("UPDATE orders SET note=:note WHERE id=:id"),
        {"note": json.dumps(ctx, ensure_ascii=False, sort_keys=True), "id": str(order.id)},
    )
    return NewPaymentOrder(
        order_no=order.order_no,
        receive_address=intent.receive_address,
        amount=amount,
        chain_id=intent.chain_id,
        token_symbol=intent.token_symbol,
        token_contract=intent.token_contract,
        token_decimals=intent.token_decimals,
        expires_at=intent.expires_at,
        required_confirmations=intent.required_confirmations,
    )


@dataclass(frozen=True)
class OrderStatus:
    order_no: str
    order_status: str
    payment_status: str | None
    receive_address: str | None
    token_symbol: str | None
    chain_id: int | None
    expected_amount_atomic: int | None
    received_amount_atomic: int | None
    confirmations: int | None
    required_confirmations: int | None
    expires_at: datetime | None
    paid: bool
    credential_ready: bool


async def get_order_status(
    db: AsyncSession, *, order_no: str, user_id: uuid.UUID,
) -> OrderStatus:
    """订单状态（供前端轮询）。只读，不改变任何状态。"""
    row = (await db.execute(
        select(Order, PaymentIntent)
        .join(PaymentIntent, PaymentIntent.order_id == Order.id, isouter=True)
        .where(Order.order_no == order_no, Order.user_id == user_id)
    )).first()
    if row is None:
        raise PaymentOrderError("order_not_found")
    order, intent = row
    paid = order.status == "paid"
    return OrderStatus(
        order_no=order.order_no,
        order_status=order.status,
        payment_status=intent.status if intent else None,
        receive_address=intent.receive_address if intent else None,
        token_symbol=intent.token_symbol if intent else None,
        chain_id=intent.chain_id if intent else None,
        expected_amount_atomic=int(intent.expected_amount_atomic) if intent else None,
        received_amount_atomic=int(intent.received_amount_atomic) if intent else None,
        confirmations=int(intent.current_confirmations) if intent else None,
        required_confirmations=int(intent.required_confirmations) if intent else None,
        expires_at=intent.expires_at if intent else None,
        paid=paid,
        credential_ready=paid,
    )


async def build_paid_credential_input(
    db: AsyncSession, *, order_no: str, user_id: uuid.UUID,
) -> CredentialBuildInput:
    """为已支付订单构造签发输入；任何不满足条件的订单都 fail-closed。"""
    order = await db.scalar(
        select(Order).where(Order.order_no == order_no, Order.user_id == user_id)
    )
    if order is None:
        raise PaymentOrderError("order_not_found")
    if order.status != "paid":
        raise PaymentOrderError("order_not_paid")
    user = await db.get(User, user_id)
    if user is None:
        raise PaymentOrderError("order_user_missing")

    try:
        ctx = json.loads(order.note or "{}")
    except (ValueError, TypeError):
        ctx = {}
    source_key = str(ctx.get("source_key") or "").strip()
    if not source_key:
        raise PaymentOrderError("order_source_key_missing")

    # 代理返佣：仅当邀请人是 active 代理时挂接，否则 None（不影响结算）。
    agent_user_id: uuid.UUID | None = None
    if user.inviter_id is not None:
        prof = await db.scalar(
            select(AgentProfile).where(
                AgentProfile.user_id == user.inviter_id,
                AgentProfile.status == "active",
            )
        )
        if prof is not None:
            agent_user_id = user.inviter_id

    # 券商返现需人工核验后才产生，签发时默认 0；后续可按订单重新签发。
    cashback = Decimal("0")
    ttl = int(getattr(settings, "PAYMENT_CREDENTIAL_TTL_SECONDS", 0) or 0)
    return CredentialBuildInput(
        order_id=order.id,
        user_id=user.id,
        source_key=source_key,
        paid_usdt=order.price_usdt,
        cashback_usdt=cashback,
        agent_user_id=agent_user_id,
        provider_user_id=None,  # 信号源归属后续绑定；当前不提前分配分成
        ttl_seconds=ttl,
    )
