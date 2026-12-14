# -*- coding: utf-8 -*-
"""V0.5 收益数据 API（第二刀）

- POST /api/performance/deals/import : VPS 定时推送历史成交（X-API-Key 机器密钥）
- GET  /api/performance/sources/{source_key}/stats : 查询信号源收益报告

去重按 deal_ticket 全局唯一；重复推送只跳过、不覆盖，保证历史永久保留。
"""
from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from fastapi import APIRouter, Depends, Header, HTTPException
from pydantic import BaseModel, Field
from sqlalchemy import func, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.ext.asyncio import AsyncSession

from ..config import settings
from ..database import get_db
from ..models import SignalAccountMeta, SignalDeal, User
from ..services.entitlements import decide_access
from ..services.performance_stats import compute_stats
from .auth import get_current_user

router = APIRouter(prefix="/api/performance", tags=["收益数据"])


# ---------- 请求模型 ----------

class DealIn(BaseModel):
    deal_ticket: str = Field(min_length=1, max_length=64)
    time_iso: str | None = None
    time_msc: int = 0
    symbol: str | None = None
    side: str | None = None
    entry: str | None = None
    volume: float = 0.0
    price: float = 0.0
    profit: float = 0.0
    swap: float = 0.0
    commission: float = 0.0
    position_id: str | None = None
    account_login: str | None = None
    server: str | None = None
    currency: str | None = None


class DealsImportRequest(BaseModel):
    source_key: str = Field(min_length=1, max_length=64)
    account_login: str | None = None
    server: str | None = None
    currency: str | None = None
    balance: float = 0.0
    as_of: str | None = None
    deals: list[DealIn] = Field(default_factory=list, max_length=20000)


class ImportResult(BaseModel):
    source_key: str
    received: int
    inserted: int
    duplicate: int
    db_total: int


# ---------- 鉴权 ----------

def _require_import_key(x_api_key: str | None) -> None:
    configured = settings.DEAL_IMPORT_API_KEY
    # 未配置密钥时一律拒绝（fail closed），避免裸露写入接口。
    if configured is None or not configured.get_secret_value():
        raise HTTPException(status_code=503, detail="成交导入未启用（未配置 API Key）")
    if x_api_key is None or x_api_key != configured.get_secret_value():
        raise HTTPException(status_code=401, detail="无效的接口密钥")


def _insert_ignore(stmt, dialect_name: str):
    """按 deal_ticket 去重插入：Postgres / SQLite 都用 ON CONFLICT DO NOTHING。"""
    if dialect_name == "postgresql":
        return pg_insert(SignalDeal).values(stmt).on_conflict_do_nothing(
            index_elements=["deal_ticket"]
        )
    return sqlite_insert(SignalDeal).values(stmt).on_conflict_do_nothing(
        index_elements=["deal_ticket"]
    )


# ---------- API ----------

@router.post("/deals/import", response_model=ImportResult, summary="VPS 导入历史成交")
async def import_deals(
    payload: DealsImportRequest,
    x_api_key: str | None = Header(default=None, alias="X-API-Key"),
    db: AsyncSession = Depends(get_db),
):
    _require_import_key(x_api_key)
    source_key = payload.source_key.strip()

    # 批量 INSERT OR IGNORE：重复 deal_ticket 静默跳过。
    # 分批控制单次 SQL 大小（每批 500 条）。
    inserted = 0
    batch_size = 500
    dialect = db.get_bind().dialect.name
    for i in range(0, len(payload.deals), batch_size):
        batch = payload.deals[i:i + batch_size]
        rows = [
            {
                "deal_ticket": d.deal_ticket.strip(),
                "source_key": source_key,
                "account_login": d.account_login or payload.account_login or "",
                "server": d.server or payload.server or "",
                "currency": d.currency or payload.currency or "",
                "time_iso": d.time_iso or "",
                "time_msc": int(d.time_msc or 0),
                "symbol": d.symbol or "",
                "side": d.side or "",
                "entry": d.entry or "",
                "volume": d.volume or 0,
                "price": d.price or 0,
                "profit": d.profit or 0,
                "swap": d.swap or 0,
                "commission": d.commission or 0,
                "position_id": d.position_id or "",
            }
            for d in batch
            if d.deal_ticket.strip()
        ]
        if not rows:
            continue
        stmt = _insert_ignore(rows, dialect)
        result = await db.execute(stmt)
        inserted += result.rowcount if result.rowcount and result.rowcount > 0 else 0
    await db.commit()

    # 更新账号元信息（整条替换，取最新上报）
    if dialect == "postgresql":
        meta_stmt = pg_insert(SignalAccountMeta).values(
            source_key=source_key,
            account_login=payload.account_login or "",
            server=payload.server or "",
            currency=payload.currency or "",
            balance=payload.balance or 0,
            as_of=payload.as_of or "",
            updated_at=datetime.now(timezone.utc),
        ).on_conflict_do_update(
            index_elements=["source_key"],
            set_={
                "account_login": payload.account_login or "",
                "server": payload.server or "",
                "currency": payload.currency or "",
                "balance": payload.balance or 0,
                "as_of": payload.as_of or "",
                "updated_at": datetime.now(timezone.utc),
            },
        )
    else:
        meta_stmt = sqlite_insert(SignalAccountMeta).values(
            source_key=source_key,
            account_login=payload.account_login or "",
            server=payload.server or "",
            currency=payload.currency or "",
            balance=payload.balance or 0,
            as_of=payload.as_of or "",
            updated_at=datetime.now(timezone.utc),
        ).on_conflict_do_update(
            index_elements=["source_key"],
            set_={
                "account_login": payload.account_login or "",
                "server": payload.server or "",
                "currency": payload.currency or "",
                "balance": payload.balance or 0,
                "as_of": payload.as_of or "",
                "updated_at": datetime.now(timezone.utc),
            },
        )
    await db.execute(meta_stmt)
    await db.commit()

    db_total = await db.scalar(
        select(func.count(SignalDeal.id)).where(SignalDeal.source_key == source_key)
    ) or 0

    return ImportResult(
        source_key=source_key,
        received=len(payload.deals),
        inserted=inserted,
        duplicate=len(payload.deals) - inserted,
        db_total=int(db_total),
    )


@router.get("/sources/{source_key}/stats", summary="查询信号源收益报告")
async def source_stats(
    source_key: str,
    user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    # 第三刀门禁：必须登录且对该信号源有有效订阅。
    # 到期但仍有未平仓（has_open_positions 由阶段3客户端上报，先占 False）
    # 可进入宽限期；此处收益查询按严格口径：到期即不再展示收益明细。
    decision = await decide_access(db, user.id, source_key.strip())
    if not decision.allowed:
        reason_msg = {
            "no_entitlement": "未订阅该信号源，请先订阅后再查看",
            "expired": "订阅已到期，请续费后再查看",
            "revoked": "订阅已被撤销，请联系客服",
        }.get(decision.reason, "无权访问该信号源")
        raise HTTPException(status_code=403, detail={
            "code": decision.reason,
            "message": reason_msg,
            "days_remaining": decision.days_remaining,
        })

    rows = await db.scalars(
        select(SignalDeal)
        .where(SignalDeal.source_key == source_key)
        .order_by(SignalDeal.time_msc.asc(), SignalDeal.id.asc())
    )
    deal_list = []
    for d in rows:
        deal_list.append({
            "time_iso": d.time_iso,
            "symbol": d.symbol,
            "side": d.side,
            "entry": d.entry,
            "volume": d.volume,
            "profit": d.profit,
            "swap": d.swap,
            "commission": d.commission,
        })

    meta_row = await db.scalar(
        select(SignalAccountMeta).where(SignalAccountMeta.source_key == source_key)
    )
    meta = None
    if meta_row:
        meta = {
            "account_login": meta_row.account_login,
            "server": meta_row.server,
            "currency": meta_row.currency,
            "balance": meta_row.balance,
            "as_of": meta_row.as_of,
        }

    try:
        return compute_stats(source_key, deal_list, meta)
    except LookupError:
        raise HTTPException(status_code=404, detail="该信号源暂无收益数据")
