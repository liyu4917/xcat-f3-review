# -*- coding: utf-8 -*-
"""整站页面支撑 API（第六刀）

- GET  /api/sources        信号广场列表（条目可见性 public/member_only；收益数字脱敏）
- GET  /api/brokers        经纪商列表（后台数据为空时前端回退内置占位）
- GET  /api/plans          套餐列表（价格后台可改，这里先给默认）
- GET  /api/agent/summary  代理中心只读摘要（非代理返回 is_agent=false）
- POST /api/orders/preview 订单预览（算价，不落库）
- POST /api/orders         创建正式订单（支付未接前只落占位订单，发权益等支付刀）

原则：收益 API 门禁一行不动；这里只提供"条目列表"和"占位订单"，不绕门禁。
"""
from __future__ import annotations

import secrets
from datetime import timedelta

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, Field
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from ..database import get_db
from ..models import AgentCommission, AgentProfile, SignalAccountMeta, SignalDeal, SignalEntitlement, User, utcnow
from .auth import get_current_user, get_current_user_optional

router = APIRouter(tags=["整站"])


# ---------- 信号广场 ----------

@router.get("/api/sources", summary="信号源列表")
async def list_sources(
    db: AsyncSession = Depends(get_db),
    user=Depends(get_current_user_optional),
):
    # 从历史成交里聚合出已有信号源
    rows = await db.execute(
        select(
            SignalDeal.source_key,
            func.count().label("n"),
        ).group_by(SignalDeal.source_key).order_by(SignalDeal.source_key)
    )
    sources = []
    for source_key, n in rows:
        # 可见性：默认完全公开（signal_account_meta 里可加 visibility 覆盖）
        meta = await db.get(SignalAccountMeta, source_key)
        visibility = "public"
        item = {
            "source_key": source_key,
            "name": (meta.account_login if meta else None) or source_key,
            "strategy": "主账号信号源",
            "tags": ["实盘", "MQL5"],
            "visibility": visibility,
        }
        # 收益数字：仅当信号源公开时给脱敏占位，绝不在此泄露真实收益
        item["visibility_public"] = visibility == "public"
        item["total_return_pct"] = None
        item["max_dd"] = None
        item["win_rate"] = None
        # 用户是否已订阅
        if user is not None:
            ent = await db.scalar(
                select(SignalEntitlement).where(
                    SignalEntitlement.user_id == user.id,
                    SignalEntitlement.source_key == source_key,
                )
            )
            item["subscribed"] = bool(ent and ent.status == "active")
        else:
            item["subscribed"] = False
        sources.append(item)

    # 无数据时给一个占位信号源，方便前台展示
    if not sources:
        sources = [{
            "source_key": "40035931", "name": "40035931", "strategy": "主账号信号源",
            "tags": ["实盘"], "visibility": "public", "visibility_public": True,
            "total_return_pct": None, "max_dd": None, "win_rate": None, "subscribed": False,
        }]
    return sources


# ---------- 经纪商 ----------

DEMO_BROKERS = [
    {"name": "TMGM", "logo": "TM", "score": 9.1, "region": "澳大利亚 ASIC",
     "tags": ["澳大利亚 ASIC 全牌照（MM）"], "slogan": "低点差 · 快速开户", "link": "#"},
    {"name": "PRCBroker", "logo": "PR", "score": 8.0, "region": "CYSEC / VFSC",
     "tags": ["CYSEC 外汇直通牌照（STP）", "VFSC 衍生品交易牌照（EP）"], "slogan": "多牌照监管", "link": "#"},
    {"name": "CG FinTech", "logo": "CG", "score": 8.9, "region": "澳大利亚 ASIC",
     "tags": ["ASIC 机构外汇代理（RTO）"], "slogan": "机构级流动性", "link": "#"},
    {"name": "D prime 德璞资本", "logo": "DP", "score": 8.9, "region": "塞浦路斯 CYSEC",
     "tags": ["CYSEC 全牌照（MM）", "ASIC 衍生品交易牌照"], "slogan": "全球多牌照", "link": "#"},
]


@router.get("/api/brokers", summary="经纪商列表")
async def list_brokers():
    # 后台录入表后续接入；当前返回占位数据
    return DEMO_BROKERS


# ---------- 套餐 ----------

DEFAULT_PLANS = [
    {"code": "free", "name": "免费推广档", "months": 1, "price": 0, "free": True, "desc": "推广期免费，需正式下单开通"},
    {"code": "m1_1", "name": "1 个月 · 单账号", "months": 1, "price": 50, "free": False, "desc": "50 USDT / 账号 / 月"},
    {"code": "m1_2", "name": "1 个月 · 双账号", "months": 1, "price": 40, "free": False, "desc": "40 USDT / 账号 / 月，2 账号起"},
    {"code": "m3", "name": "3 个月 · 季付", "months": 1, "price": 45, "free": False, "desc": "45 USDT / 账号 / 月"},
]


@router.get("/api/site/plans", summary="套餐列表（整站自持，不依赖 plans 表）")
async def list_plans():
    return DEFAULT_PLANS


# ---------- 代理摘要 ----------

@router.get("/api/agent/summary", summary="代理中心摘要")
async def agent_summary(
    db: AsyncSession = Depends(get_db),
    user=Depends(get_current_user_optional),
):
    if user is None:
        return {"is_agent": False}
    prof = await db.scalar(select(AgentProfile).where(AgentProfile.user_id == user.id))
    if prof is None or prof.status != "active":
        return {"is_agent": False}
    invited = await db.scalar(
        select(func.count()).select_from(User).where(User.inviter_id == user.id)
    )
    total = await db.scalar(
        select(func.coalesce(func.sum(AgentCommission.amount_usdt), 0)).where(
            AgentCommission.agent_id == prof.id, AgentCommission.status != "reversed"
        )
    )
    return {
        "is_agent": True,
        "invite_code": user.invite_code or "",
        "invite_url": "https://new.xcatfx.com/register?ref=" + (user.invite_code or ""),
        "invited_count": invited or 0,
        "subscribed_count": 0,
        "total_commission": float(total or 0),
    }


# ---------- 订单（占位） ----------

class OrderIn(BaseModel):
    source_key: str = Field(min_length=1, max_length=64)
    plan_code: str = Field(min_length=1, max_length=32)
    accounts: int = Field(default=1, ge=1, le=100)
    months: int = Field(default=1, ge=1, le=36)
    amount: float = 0


@router.post("/api/site/orders/preview", summary="订单预览（算价不落库）")
async def order_preview(data: OrderIn):
    plan = next((p for p in DEFAULT_PLANS if p["code"] == data.plan_code), None)
    unit = 0 if (plan and plan["free"]) else (plan["price"] if plan else 0)
    amount = round(unit * data.accounts * data.months, 2)
    return {"amount": amount, "currency": "USDT", "plan": plan}


@router.post("/api/site/orders", summary="创建订单（占位，支付刀接真实结算）")
async def create_order(
    data: OrderIn,
    db: AsyncSession = Depends(get_db),
    user=Depends(get_current_user),
):
    # 支付未接前：只返回占位订单号，不落库、不发权益。防止绕过支付拿权益。
    order_no = "DEMO-" + secrets.token_hex(6).upper()
    return {"order_no": order_no, "status": "pending", "amount": data.amount, "note": "支付接口未接，占位订单"}
