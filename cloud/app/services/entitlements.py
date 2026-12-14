# -*- coding: utf-8 -*-
"""第三刀：订阅权益门禁核心逻辑（纯函数 + 查询，不依赖 HTTP）。

规则（已拍板）：
- 用户必须登录且对该信号源有有效订阅，才能查看收益 / 跟单。
- 权益 status=active 且 expires_at > now 才算有效。
- 到期后进入"跟单宽限期"：有未平仓的继续跟开/跟平，全部平仓后停止。
  （宽限期的未平仓判定依赖 active_mappings，属于阶段 3 客户端联动；
  本模块先提供 has_open_positions 参数占位，服务端门禁先按权益有效期判断。）
- 一个用户可订阅多个信号源，按 source_key 隔离。
"""
from __future__ import annotations

import math
from dataclasses import dataclass
from datetime import datetime, timezone

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from ..models import SignalEntitlement, utcnow


@dataclass
class AccessDecision:
    """门禁判定结果。"""
    allowed: bool
    reason: str            # ok / no_entitlement / expired / revoked
    max_followers: int = 0
    days_remaining: int = 0
    grace: bool = False    # 到期但仍有未平仓 → 跟单宽限期

    def as_dict(self) -> dict:
        return {
            "allowed": self.allowed,
            "reason": self.reason,
            "max_followers": self.max_followers,
            "days_remaining": self.days_remaining,
            "grace": self.grace,
        }


def _as_utc(dt: datetime) -> datetime:
    """SQLite 读回的 datetime 可能是 naive；统一按 UTC 处理，兼容 PG aware。"""
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt


def days_left(expires_at: datetime, now: datetime | None = None) -> int:
    now = now or utcnow()
    return max(0, math.ceil((_as_utc(expires_at) - _as_utc(now)).total_seconds() / 86400))


def is_effectively_active(
    ent: SignalEntitlement | None,
    now: datetime | None = None,
    has_open_positions: bool = False,
) -> AccessDecision:
    """根据权益行判断门禁。

    has_open_positions：该订阅是否仍有未平仓跟单仓（阶段 3 由客户端上报）。
    - 有效期内：allowed=True
    - 已到期但仍有未平仓：allowed=True, grace=True（只放行跟开/跟平到全平）
    - 已到期且无未平仓 / 已撤销 / 无权益：allowed=False
    """
    if ent is None:
        return AccessDecision(False, "no_entitlement")
    if ent.status == "revoked":
        return AccessDecision(False, "revoked", max_followers=ent.max_followers)
    now = now or utcnow()
    remaining = days_left(ent.expires_at, now)
    if ent.status == "active" and _as_utc(ent.expires_at) > _as_utc(now):
        return AccessDecision(True, "ok", max_followers=ent.max_followers, days_remaining=remaining)
    # 状态 active 但已过期，或状态已是 expired：进入宽限期判定
    if has_open_positions:
        return AccessDecision(
            True, "expired", max_followers=ent.max_followers,
            days_remaining=0, grace=True,
        )
    return AccessDecision(False, "expired", max_followers=ent.max_followers, days_remaining=0)


async def get_entitlement(
    db: AsyncSession, user_id, source_key: str
) -> SignalEntitlement | None:
    return await db.scalar(
        select(SignalEntitlement).where(
            SignalEntitlement.user_id == user_id,
            SignalEntitlement.source_key == source_key,
        )
    )


async def decide_access(
    db: AsyncSession, user_id, source_key: str, has_open_positions: bool = False
) -> AccessDecision:
    """查询权益并给出门禁判定。"""
    ent = await get_entitlement(db, user_id, source_key)
    return is_effectively_active(ent, has_open_positions=has_open_positions)


def entitlement_out(ent: SignalEntitlement, now: datetime | None = None) -> dict:
    """输出给"我的订阅"页的单条权益。"""
    now = now or utcnow()
    remaining = days_left(ent.expires_at, now)
    status = ent.status
    if status == "active" and _as_utc(ent.expires_at) <= _as_utc(now):
        status = "expired"
    return {
        "source_key": ent.source_key,
        "max_followers": ent.max_followers,
        "status": status,
        "grant_source": ent.grant_source,
        "started_at": ent.starts_at,
        "expires_at": ent.expires_at,
        "days_remaining": remaining,
        "note": ent.note,
    }
