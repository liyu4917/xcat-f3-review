# -*- coding: utf-8 -*-
"""第四刀：用户端支付路由。

- POST /api/payments/orders              创建真实支付订单（收款地址/金额/TTL）
- GET  /api/payments/orders/{order_no}   订单状态（前端轮询）
- POST /api/payments/orders/{order_no}/credential  已支付订单签发激活凭据

全部需要登录；配置未齐一律 fail-closed（503/明确错误码），不落假订单。
"""
from __future__ import annotations

import asyncio

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, Field
from sqlalchemy.ext.asyncio import AsyncSession

from ..config import settings
from ..database import get_db
from ..models import User
from ..services.payment_credential import issue_credential
from ..services.payment_intents import (
    PaymentPreflightError, build_payment_preflight,
)
from ..services.rpc_config import build_default_rpc
from ..services.payment_orders import (
    OrderQuoteError, PaymentOrderError,
    build_paid_credential_input, create_payment_order, get_order_status,
)
from .auth import get_current_user

router = APIRouter(tags=["用户支付"])


def _preflight():
    """RPC 预检是同步阻塞的 I/O，放到线程池，不堵事件循环。

    第四刀：注入零参 RPC 工厂（多节点故障切换客户端），RPC 全部配置化。
    """
    return build_payment_preflight(settings, rpc_factory=build_default_rpc)


class PaymentOrderIn(BaseModel):
    source_key: str = Field(min_length=1, max_length=64)
    plan_code: str = Field(min_length=1, max_length=32)
    accounts: int = Field(default=1, ge=1, le=100)
    months: int = Field(default=1, ge=1, le=36)
    # 兼容前端可能传 amount；服务端绝不采信，仅算价用。
    amount: float | None = None


@router.post("/api/payments/orders", summary="创建真实支付订单")
async def api_create_payment_order(
    data: PaymentOrderIn,
    db: AsyncSession = Depends(get_db),
    user: User = Depends(get_current_user),
):
    try:
        preflight = await asyncio.to_thread(_preflight)
    except PaymentPreflightError as exc:
        # 配置/RPC 未齐：明确拒绝，不落任何订单。
        raise HTTPException(503, {"code": exc.code, "detail": "payment_not_ready"}) from None
    except Exception:
        raise HTTPException(503, {"code": "payment_preflight_failed"}) from None

    try:
        result = await create_payment_order(
            db, user_id=user.id, source_key=data.source_key.strip(),
            plan_code=data.plan_code, accounts=data.accounts, months=data.months,
            preflight=preflight,
        )
        await db.commit()
    except (OrderQuoteError, PaymentOrderError) as exc:
        await db.rollback()
        raise HTTPException(400, {"code": exc.code}) from None
    except Exception:
        await db.rollback()
        raise HTTPException(409, {"code": "order_create_conflict_or_invalid"}) from None

    return {
        "order_no": result.order_no,
        "status": result.status,
        "amount": format(result.amount, "f"),
        "currency": result.token_symbol,
        "chain_id": result.chain_id,
        "token_contract": result.token_contract,
        "token_decimals": result.token_decimals,
        "receive_address": result.receive_address,
        "expires_at": result.expires_at.isoformat(),
        "required_confirmations": result.required_confirmations,
        "pay_url": f"/pay?order={result.order_no}",
    }


@router.get("/api/payments/orders/{order_no}", summary="订单支付状态")
async def api_payment_order_status(
    order_no: str,
    db: AsyncSession = Depends(get_db),
    user: User = Depends(get_current_user),
):
    try:
        s = await get_order_status(db, order_no=order_no, user_id=user.id)
    except PaymentOrderError as exc:
        raise HTTPException(404, {"code": exc.code}) from None
    return {
        "order_no": s.order_no,
        "order_status": s.order_status,
        "payment_status": s.payment_status,
        "receive_address": s.receive_address,
        "token_symbol": s.token_symbol,
        "chain_id": s.chain_id,
        "expected_amount_atomic": s.expected_amount_atomic,
        "received_amount_atomic": s.received_amount_atomic,
        "confirmations": s.confirmations,
        "required_confirmations": s.required_confirmations,
        "expires_at": s.expires_at.isoformat() if s.expires_at else None,
        "paid": s.paid,
        "credential_ready": s.credential_ready,
    }


@router.post("/api/payments/orders/{order_no}/credential", summary="已支付订单签发激活凭据")
async def api_issue_order_credential(
    order_no: str,
    db: AsyncSession = Depends(get_db),
    user: User = Depends(get_current_user),
):
    try:
        cred_input = await build_paid_credential_input(
            db, order_no=order_no, user_id=user.id,
        )
    except PaymentOrderError as exc:
        code = exc.code
        if code == "order_not_found":
            raise HTTPException(404, {"code": code}) from None
        # order_not_paid 等：拒绝签发
        raise HTTPException(409, {"code": code}) from None

    payload, signature = issue_credential(cred_input)
    return {"credential": payload, "credential_sig": signature}
