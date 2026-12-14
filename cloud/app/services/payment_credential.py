# -*- coding: utf-8 -*-
"""第四刀：服务端唯一的订单凭据签发方 + 验签方。

设计原则（可与 routers/settlement_api.py 的激活接口共用）：
- 金额、受益人、用户、信号源全部来自服务端可信数据，客户端不可篡改。
- 签发与验签必须是同一套实现，否则会出现"签发方能签、验签方不认"的裂缝。
- 凭据只描述"订单已支付 + 应结算给谁"，不含任何隐私/密钥材料。
- HMAC key 默认复用 settings.SECRET_KEY；也可用独立的 PAYMENT_CREDENTIAL_SECRET，
  但签发方与验签方必须在同一次部署里用同一个 key，否则一律验签失败（fail-closed）。

凭据字段（与 settlement.OrderCredential 一一对应）：
  order_id, user_id, source_key, paid_usdt, cashback_usdt,
  agent_user_id, provider_user_id
可选：
  issued_at, expires_at  —— 防止凭据被无限期重放（非核心，激活还有 nonce 兜底）
"""
from __future__ import annotations

import hashlib
import hmac
import json
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from typing import Any

from ..config import settings

# 凭据签名用的 key：优先独立密钥，未配置则回落到 SECRET_KEY（与验签方一致）。
def _signing_key() -> bytes:
    key = getattr(settings, "PAYMENT_CREDENTIAL_SECRET", None)
    # SecretStr 需要 get_secret_value()；空 SecretStr 也要回落。
    if key is not None and hasattr(key, "get_secret_value"):
        key = key.get_secret_value()
    if not key:
        key = settings.SECRET_KEY
    if isinstance(key, str):
        key = key.encode("utf-8")
    return key


def _canonical(payload: dict[str, Any]) -> bytes:
    """稳定序列化：排序键、紧凑分隔、金额用字符串——保证签发/验签逐字节一致。"""
    return json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


def sign_credential(payload: dict[str, Any]) -> str:
    """对凭据载荷签名；只接受普通 dict，调用方负责字段来源可信。"""
    if not isinstance(payload, dict):
        raise ValueError("payload must be a dict")
    return hmac.new(_signing_key(), _canonical(payload), hashlib.sha256).hexdigest()


def verify_credential(payload: dict[str, Any], signature: str | None) -> bool:
    """常量时间验签；签名缺失/格式错误一律 False。"""
    if not isinstance(payload, dict) or not isinstance(signature, str) or len(signature) != 64:
        return False
    try:
        expected = sign_credential(payload)
    except Exception:
        return False
    return hmac.compare_digest(expected, signature.strip().lower())


def _dec_str(v: Any) -> str:
    """金额统一成字符串表示，避免 float 精度与签发/验签不一致。"""
    if isinstance(v, Decimal):
        return format(v, "f")
    try:
        d = v if isinstance(v, Decimal) else Decimal(str(v))
        if not d.is_finite():
            raise InvalidOperation
        return format(d, "f")
    except (InvalidOperation, TypeError, ValueError):
        raise ValueError("invalid monetary value in credential") from None


@dataclass(frozen=True)
class CredentialBuildInput:
    """构造凭据所需的全部服务端可信字段。"""
    order_id: uuid.UUID | str
    user_id: uuid.UUID | str
    source_key: str
    paid_usdt: Decimal | str
    cashback_usdt: Decimal | str = Decimal("0")
    agent_user_id: uuid.UUID | str | None = None
    provider_user_id: uuid.UUID | str | None = None
    ttl_seconds: int = 0  # 0 表示不写过期（向后兼容历史激活）


def build_credential(data: CredentialBuildInput, *, now: datetime | None = None) -> dict[str, Any]:
    """从服务端可信数据构造凭据载荷。金额一律字符串化，ID 一律字符串化。"""
    if not data.source_key or not str(data.source_key).strip():
        raise ValueError("source_key required")
    payload: dict[str, Any] = {
        "version": 1,
        "order_id": str(data.order_id),
        "user_id": str(data.user_id),
        "source_key": str(data.source_key),
        "paid_usdt": _dec_str(data.paid_usdt),
        "cashback_usdt": _dec_str(data.cashback_usdt),
        "agent_user_id": str(data.agent_user_id) if data.agent_user_id else None,
        "provider_user_id": str(data.provider_user_id) if data.provider_user_id else None,
    }
    if data.ttl_seconds and data.ttl_seconds > 0:
        t = now or datetime.now(timezone.utc)
        payload["issued_at"] = t.isoformat()
        payload["expires_at"] = (t + timedelta(seconds=data.ttl_seconds)).isoformat()
    return payload


def issue_credential(data: CredentialBuildInput, *, now: datetime | None = None) -> tuple[dict[str, Any], str]:
    """签发：返回 (payload, signature)。这是全系统唯一允许的签发入口。"""
    payload = build_credential(data, now=now)
    return payload, sign_credential(payload)


def parse_credential(payload: dict[str, Any]) -> dict[str, Any]:
    """把已验签的载荷解析成激活结算可用的规范化字段。"""
    try:
        out = {
            "order_id": str(payload["order_id"]),
            "user_id": str(payload["user_id"]),
            "source_key": str(payload["source_key"]),
            "paid_usdt": Decimal(str(payload["paid_usdt"])),
            "cashback_usdt": Decimal(str(payload.get("cashback_usdt", "0"))),
            "agent_user_id": str(payload["agent_user_id"]) if payload.get("agent_user_id") else None,
            "provider_user_id": str(payload["provider_user_id"]) if payload.get("provider_user_id") else None,
        }
    except (KeyError, InvalidOperation, TypeError, ValueError):
        raise ValueError("malformed credential payload") from None
    exp = payload.get("expires_at")
    if exp:
        try:
            if datetime.fromisoformat(str(exp)) < datetime.now(timezone.utc):
                raise ValueError("credential expired")
        except (TypeError, ValueError):
            raise ValueError("credential expired") from None
    return out
