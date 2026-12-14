# -*- coding: utf-8 -*-
"""F3 故障解除专用凭证 · 服务端签发（会员服务器真实签发接口）。

契约与 Worker 侧 f3_trusted_clear.py 逐字对齐（GPT P1-3 裁决）：
- RS256 非对称：私钥只留服务端；Worker 只持公钥环离线验签。
- claims: iss/aud/purpose/sub/role/iat/exp/jti/worker_id/fault_event_id，header 带 kid。
- role ∈ {super_admin, operator}；审批人必须 super_admin（由 Worker 侧验签 pair 保证）；
  操作人与审批人必须是两个不同 sub（Worker 侧校验）。
- exp = iat + lifetime（≤300s，5 分钟离线吊销窗口）；jti = uuid4。
- worker_id / fault_event_id 生产必须给出并精确绑定。

身份真伪不在本模块判断——admin_id/role 必须由调用方（router）在真实登录+查库后传入。
"""
from __future__ import annotations

import base64
import json
import time
import uuid

from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import padding, rsa

EXPECTED_ISS = "xcat-member-server"
EXPECTED_AUD = "xcat-f3-clear-fault"
EXPECTED_PURPOSE = "clear_worker_fault"
ALG_RS256 = "RS256"
MAX_LIFETIME_SEC = 300
ALLOWED_ROLES = frozenset({"super_admin", "operator"})


class CredentialError(ValueError):
    """签发失败（fail-closed）：任何字段/密钥/约束不符都拒绝。"""


def _b64url(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def load_private_key(private_key_pem: bytes) -> rsa.RSAPrivateKey:
    """加载并校验服务端 RSA 私钥（fail-closed）。"""
    try:
        key = serialization.load_pem_private_key(private_key_pem, password=None)
    except Exception as exc:  # noqa: BLE001
        raise CredentialError(f"cannot load private key: {exc}") from exc
    if not isinstance(key, rsa.RSAPrivateKey):
        raise CredentialError("private key is not RSA")
    return key


def load_private_key_from_file(path: str) -> rsa.RSAPrivateKey:
    """从受控路径读取私钥；路径/文件异常一律 fail-closed。"""
    if not path or not str(path).strip():
        raise CredentialError("private key path is empty")
    with open(path, "rb") as fh:
        return load_private_key(fh.read())


def issue_clear_fault_credential(
    private_key: rsa.RSAPrivateKey,
    kid: str,
    admin_id: str,
    role: str,
    *,
    worker_id: str,
    fault_event_id: str,
    issuer: str = EXPECTED_ISS,
    audience: str = EXPECTED_AUD,
    purpose: str = EXPECTED_PURPOSE,
    lifetime_sec: int = MAX_LIFETIME_SEC,
    issued_at: int | None = None,
    jti: str | None = None,
) -> tuple[str, dict]:
    """签发一张 F3 专用 clear_fault 凭证，返回 (token, audit_meta)。

    audit_meta 仅含可审计字段，绝不含 token 原文。
    """
    if role not in ALLOWED_ROLES:
        raise CredentialError(f"role not allowed: {role}")
    if not isinstance(lifetime_sec, int) or not (0 < lifetime_sec <= MAX_LIFETIME_SEC):
        raise CredentialError("lifetime_sec must be an int in (0, 300]")
    if not str(kid).strip():
        raise CredentialError("kid must be non-empty")
    if not str(worker_id).strip() or not str(fault_event_id).strip():
        raise CredentialError("worker_id and fault_event_id are required")
    # GPT 终审 P2：带首尾空白的目标值拒绝（不自动 strip），与 router 层一致，
    # 防止凭证绑定值与 Worker 实际标识出现字节级不匹配。claims 结构不变。
    if (str(worker_id) != str(worker_id).strip()
            or str(fault_event_id) != str(fault_event_id).strip()):
        raise CredentialError("worker_id and fault_event_id must not have leading/trailing whitespace")
    if not str(admin_id).strip():
        raise CredentialError("admin_id is required")

    now = int(time.time()) if issued_at is None else int(issued_at)
    final_jti = str(uuid.uuid4()) if jti is None else str(jti)
    header = {"alg": ALG_RS256, "typ": "JWT", "kid": str(kid)}
    payload = {
        "iss": issuer,
        "aud": audience,
        "purpose": purpose,
        "sub": str(admin_id),
        "role": role,
        "iat": now,
        "exp": now + int(lifetime_sec),
        "jti": final_jti,
        "worker_id": str(worker_id),
        "fault_event_id": str(fault_event_id),
    }
    h = _b64url(json.dumps(header, separators=(",", ":"), sort_keys=True).encode("utf-8"))
    p = _b64url(json.dumps(payload, separators=(",", ":"), sort_keys=True).encode("utf-8"))
    signing_input = f"{h}.{p}".encode("ascii")
    sig = private_key.sign(signing_input, padding.PKCS1v15(), hashes.SHA256())
    token = f"{h}.{p}.{_b64url(sig)}"
    meta = {
        "jti": final_jti,
        "kid": str(kid),
        "admin_id": str(admin_id),
        "role": role,
        "worker_id": str(worker_id),
        "fault_event_id": str(fault_event_id),
        "issued_at": now,
        "expires_at": now + int(lifetime_sec),
    }
    return token, meta
