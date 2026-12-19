# -*- coding: utf-8 -*-
"""relay 端订阅凭证（"钥匙"）验签 —— 纯本地, 不查库不联网.

与会员站 app/services/subscription_credential.py 的格式严格一致:
    XCATSUB1.<base64url(payload_json)>.<base64url(ed25519_sig)>

relay 只持 **公钥**, 私钥永远留在会员站服务端. 验签通过后从 payload 读出
uid / src / max / exp, 供 relay 按 uid 数活跃连接实现账号数门禁.

设计红线:
- 验签是纯 CPU 运算, 无 I/O, 不查库不联网 -> 快车道延迟不受影响.
- 只在 hello（连接建立）时校验一次, 之后事件推送路径完全不碰.
- 任何异常一律 fail-closed（拒绝连接）, 不降级放行.
"""
from __future__ import annotations

import base64
import json
import time
from dataclasses import dataclass
from typing import Optional

PREFIX = "XCATSUB1"


class CredentialError(RuntimeError):
    pass


@dataclass
class SubscriptionInfo:
    user_id: str
    source_key: str
    max_accounts: int
    expires_at: int
    issued_at: int
    nonce: str


def _b64d(text: str) -> bytes:
    pad = "=" * (-len(text) % 4)
    return base64.urlsafe_b64decode(text + pad)


def load_public_key(pem_or_path: str):
    """接受 PEM 文本或 PEM 文件路径. 失败抛 CredentialError."""
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

    if not pem_or_path:
        raise CredentialError("subscription public key not configured")
    pem = pem_or_path.strip()
    if "BEGIN" not in pem:
        try:
            pem = open(pem, encoding="ascii").read()
        except OSError as exc:
            raise CredentialError(f"public key file unreadable: {exc}") from exc
    try:
        key = serialization.load_pem_public_key(pem.encode("ascii"))
        assert isinstance(key, Ed25519PublicKey)
    except Exception as exc:
        raise CredentialError(f"public key invalid: {exc}") from exc
    return key


def verify_subscription(
    code: str, *, public_key, now_ms: Optional[int] = None,
    clock_skew_ms: int = 120_000,
) -> SubscriptionInfo:
    """验签 + 解析. 失败一律 CredentialError (fail-closed)."""
    from cryptography.exceptions import InvalidSignature

    parts = (code or "").strip().split(".")
    if len(parts) != 3 or parts[0] != PREFIX:
        raise CredentialError("credential format invalid")
    try:
        payload = _b64d(parts[1])
        sig = _b64d(parts[2])
    except Exception as exc:
        raise CredentialError("credential decode failed") from exc
    try:
        public_key.verify(sig, payload)
    except InvalidSignature as exc:
        raise CredentialError("credential signature invalid") from exc
    except Exception as exc:
        raise CredentialError("credential verify failed") from exc
    try:
        obj = json.loads(payload.decode("utf-8"))
        if obj.get("v") != 1:
            raise ValueError("version")
        info = SubscriptionInfo(
            user_id=str(obj["uid"]),
            source_key=str(obj["src"]),
            max_accounts=int(obj["max"]),
            expires_at=int(obj["exp"]),
            issued_at=int(obj["iat"]),
            nonce=str(obj.get("n", "")),
        )
    except Exception as exc:
        raise CredentialError("credential payload malformed") from exc
    now_s = int((now_ms if now_ms is not None else time.time() * 1000) / 1000)
    if info.expires_at + int(clock_skew_ms / 1000) <= now_s:
        raise CredentialError("credential expired")
    if info.max_accounts < 1:
        raise CredentialError("credential max_accounts invalid")
    return info
