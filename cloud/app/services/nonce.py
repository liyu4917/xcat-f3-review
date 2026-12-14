# -*- coding: utf-8 -*-
"""整改 P1：激活上报 nonce 一次性挑战（防伪造/重放）。

用户拍板：激活只需 JWT 登录态 + 从账号归属两层校验；机器码不参与激活，
换电脑不卡（换机走已有的强制接管机制）。nonce 是"从账号归属"这层的
可信度加固：证明请求方持有服务端为这次绑定下发的一次性挑战，且没被重放。

流程：
  1. 客户端在软件里点"绑定主账号" → 先向会员站申请 nonce
     （服务端校验 JWT，签发绑定 user/order/source/account 的短效 nonce）
  2. 客户端上报激活时带上 nonce
  3. 服务端校验 nonce 未过期、未消费、字段匹配 → 消费后放行
"""
from __future__ import annotations

import secrets
import uuid
from datetime import timedelta, timezone

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from ..guard_models import ActivationNonce
from ..models import utcnow

DEFAULT_TTL_SECONDS = 300


async def issue_nonce(
    db: AsyncSession, *, user_id, order_id, source_key, from_account,
    broker_server=None, ttl_seconds=DEFAULT_TTL_SECONDS,
) -> ActivationNonce:
    """签发一次性挑战（调用方需已校验 JWT）。"""
    nonce = secrets.token_urlsafe(24)
    n = ActivationNonce(
        id=uuid.uuid4(), nonce=nonce, user_id=user_id, order_id=order_id,
        source_key=source_key, from_account=from_account,
        broker_server=broker_server,
        expires_at=utcnow() + timedelta(seconds=ttl_seconds),
        consumed="0",
    )
    db.add(n)
    await db.flush()
    return n


async def consume_nonce(
    db: AsyncSession, *, nonce: str, user_id, order_id, source_key, from_account,
) -> bool:
    """校验并消费 nonce。任何字段不匹配 / 过期 / 已消费 → False。"""
    n = await db.scalar(select(ActivationNonce).where(ActivationNonce.nonce == nonce))
    if n is None:
        return False
    if str(n.user_id) != str(user_id) or n.order_id != order_id:
        return False
    if n.source_key != source_key or n.from_account != from_account:
        return False
    if n.consumed == "1":
        return False
    exp = n.expires_at
    if exp.tzinfo is None:
        exp = exp.replace(tzinfo=timezone.utc)
    if exp < utcnow():
        return False
    n.consumed = "1"
    await db.flush()
    return True
