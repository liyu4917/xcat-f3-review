# -*- coding: utf-8 -*-
"""
P1-3 可信身份认证（GPT 最终裁决 2026-12-13）：RS256 专用凭证 + worker 离线验签。

设计契约（GPT 裁决原文要点）：
- 路径 A：worker 本地离线验签，不联网；不采用 HS256 共享 SECRET_KEY。
- 密钥：RS256 非对称。会员服务器持私钥签发；worker 只持公钥验签。
- 专用凭证（不是普通 admin 登录 JWT），claims：
    iss=pissuer, aud="xcat-f3-clear-fault", purpose="clear_worker_fault",
    sub=<admin-uuid>, role in {super_admin, operator}, iat, exp(iat+300), jti, kid(header),
    worker_id=<允许解除的 worker>, fault_event_id=<允许解除的故障事件>
- 角色：操作人 operator 或 super_admin；审批人必须 super_admin；两个 sub 必须不同。
- 有效期：5 分钟；校验 exp 与 iat（拒绝未来 iat、过期 exp、过期窗口外）。
- JTI 默认 uuid4（密码学随机）；服务端签发时必须保证唯一，worker 侧一次性消费防重放。
- 目标绑定：低层验签器在调用方给出 expected_worker_id / expected_fault_event_id 时精确匹配；
  生产 CLI 始终给出这两个期望值，未绑定或绑定到其他 worker/事件的凭证一律拒绝。
- 审计只记录身份/角色/jti/验证结果，不保存 token 原文。

本模块分两端：
- 签发端 issue_clear_fault_credential()：会员服务器参考实现（私钥只留服务端）。
- 验签端 verify_clear_fault_credential() / verify_clear_fault_pair()：worker 离线用，只持公钥环。

纯 cryptography 实现 RS256（worker 环境无 PyJWT），零新增依赖。
token 传递不经过本模块 CLI；由调用方经 stdin / ACL 临时文件读入后传入。
"""
from __future__ import annotations

import base64
import json
import time
import uuid
from dataclasses import dataclass

from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import padding, rsa
from cryptography.exceptions import InvalidSignature

# ---- 专用凭证固定约束（精确匹配，防令牌混用） ----
EXPECTED_ISS = "xcat-member-server"
EXPECTED_AUD = "xcat-f3-clear-fault"
EXPECTED_PURPOSE = "clear_worker_fault"
ALG_RS256 = "RS256"
MAX_LIFETIME_SEC = 300  # 5 分钟（GPT 裁决：接受约 5 分钟离线吊销窗口）
CLOCK_SKEW_SEC = 0      # 严格：iat 不得晚于 now，exp 必须晚于 now
AUTH_METHOD_TRUSTED = "rs256_dual_admin_v1"  # 审计记录的可信认证方法标识

OPERATOR_ROLES = frozenset({"operator", "super_admin"})
APPROVER_ROLES = frozenset({"super_admin"})


class CredentialError(ValueError):
    """凭证验签失败（fail-closed）：任何字段/签名/时效不符都拒绝。"""


@dataclass(frozen=True)
class VerifiedIdentity:
    """验签通过的可信身份（审计只记录这些字段，不含 token 原文）。"""
    admin_id: str
    role: str
    jti: str
    kid: str
    issued_at: int
    expires_at: int
    worker_id: str | None = None
    fault_event_id: str | None = None


def _b64url_encode(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def _b64url_decode(seg: str) -> bytes:
    if not isinstance(seg, str) or not seg:
        raise CredentialError("empty base64url segment")
    pad = "=" * (-len(seg) % 4)
    try:
        return base64.urlsafe_b64decode(seg + pad)
    except Exception as exc:  # noqa: BLE001
        raise CredentialError(f"bad base64url: {exc}") from exc


def _json_loads(seg: bytes, what: str) -> dict:
    try:
        obj = json.loads(seg.decode("utf-8"))
    except Exception as exc:  # noqa: BLE001
        raise CredentialError(f"bad {what} json: {exc}") from exc
    if not isinstance(obj, dict):
        raise CredentialError(f"{what} is not object")
    return obj


# ==================================================================
# 签发端（会员服务器参考实现；私钥只留服务端，绝不进 worker）
# ==================================================================

def issue_clear_fault_credential(
    private_key_pem: bytes,
    kid: str,
    admin_id: str,
    role: str,
    *,
    issuer: str = EXPECTED_ISS,
    audience: str = EXPECTED_AUD,
    purpose: str = EXPECTED_PURPOSE,
    lifetime_sec: int = MAX_LIFETIME_SEC,
    issued_at: int | None = None,
    jti: str | None = None,
    worker_id: str | None = None,
    fault_event_id: str | None = None,
) -> str:
    """签发专用 clear_fault 凭证（RS256）。

    参数 admin_id/role 必须由调用方（会员服务器）在真实登录+查库后传入，
    本函数不验证身份真伪——它是签发器，信任边界在服务端。

    GPT 第四轮整改：
    - jti 默认 uuid4（密码学随机），不再用 "cf-{now}-{admin_id}"（同秒重复会撞）；
    - worker_id / fault_event_id 为目标绑定声明。生产签发必须给出；本低层函数保留
      可选参数只为兼容既有单元测试的 RS256 机制验证，生产 CLI 验签时强制要求匹配。
    """
    if role not in (OPERATOR_ROLES | APPROVER_ROLES):
        raise CredentialError(f"role not allowed: {role}")
    now = int(time.time()) if issued_at is None else int(issued_at)
    header = {"alg": ALG_RS256, "typ": "JWT", "kid": str(kid)}
    payload = {
        "iss": issuer,
        "aud": audience,
        "purpose": purpose,
        "sub": str(admin_id),
        "role": role,
        "iat": now,
        "exp": now + int(lifetime_sec),
        "jti": str(jti) if jti is not None else str(uuid.uuid4()),
    }
    if worker_id is not None:
        if not str(worker_id).strip():
            raise CredentialError("worker_id must be non-empty when provided")
        payload["worker_id"] = str(worker_id)
    if fault_event_id is not None:
        if not str(fault_event_id).strip():
            raise CredentialError("fault_event_id must be non-empty when provided")
        payload["fault_event_id"] = str(fault_event_id)
    h = _b64url_encode(json.dumps(header, separators=(",", ":"), sort_keys=True).encode("utf-8"))
    p = _b64url_encode(json.dumps(payload, separators=(",", ":"), sort_keys=True).encode("utf-8"))
    signing_input = f"{h}.{p}".encode("ascii")
    key = serialization.load_pem_private_key(private_key_pem, password=None)
    if not isinstance(key, rsa.RSAPrivateKey):
        raise CredentialError("private key is not RSA")
    sig = key.sign(signing_input, padding.PKCS1v15(), hashes.SHA256())
    return f"{h}.{p}.{_b64url_encode(sig)}"


# ==================================================================
# 验签端（worker 离线；只持公钥环 {kid: public_key_pem}）
# ==================================================================

def verify_clear_fault_credential(
    token: str,
    public_keys: dict[str, bytes],
    *,
    now: int | None = None,
    expected_role: frozenset[str] | set[str] | None = None,
    expected_worker_id: str | None = None,
    expected_fault_event_id: str | None = None,
) -> VerifiedIdentity:
    """离线验签单个专用凭证。任何失败抛 CredentialError（fail-closed）。

    public_keys: {kid: PEM 公钥 bytes}；kid 不存在即拒绝（支持密钥轮换）。
    expected_role: 若给定，role 必须属于该集合（操作人/审批人角色门禁）。
    expected_worker_id / expected_fault_event_id: 若给定，凭证必须携带同名 claim 且
    精确相等；缺失或不等即拒绝。生产 CLI 始终给出这两个期望值（目标绑定）。
    """
    if not isinstance(token, str) or token.count(".") != 2:
        raise CredentialError("token must be compact JWS with 3 segments")
    h_seg, p_seg, s_seg = token.split(".")

    header = _json_loads(_b64url_decode(h_seg), "header")
    # 关键：强制 alg=RS256，防算法混淆（none / HS256 等）
    if header.get("alg") != ALG_RS256:
        raise CredentialError(f"alg mismatch: {header.get('alg')}")
    if header.get("typ") not in (None, "JWT"):
        raise CredentialError(f"typ mismatch: {header.get('typ')}")
    kid = header.get("kid")
    if not isinstance(kid, str) or not kid:
        raise CredentialError("kid missing")
    if kid not in public_keys:
        raise CredentialError(f"unknown kid: {kid}")

    # 验签（签名覆盖 header.payload，RS256 = PKCS1v15 + SHA256）
    signing_input = f"{h_seg}.{p_seg}".encode("ascii")
    sig = _b64url_decode(s_seg)
    pub = serialization.load_pem_public_key(public_keys[kid])
    if not isinstance(pub, rsa.RSAPublicKey):
        raise CredentialError("public key is not RSA")
    try:
        pub.verify(sig, signing_input, padding.PKCS1v15(), hashes.SHA256())
    except InvalidSignature as exc:
        raise CredentialError("invalid signature") from exc
    except Exception as exc:  # noqa: BLE001
        raise CredentialError(f"verify error: {exc}") from exc

    payload = _json_loads(_b64url_decode(p_seg), "payload")
    # claims 精确校验（防把普通登录令牌/伪造令牌拿来解除故障）
    if payload.get("iss") != EXPECTED_ISS:
        raise CredentialError("iss mismatch")
    if payload.get("aud") != EXPECTED_AUD:
        raise CredentialError("aud mismatch")
    if payload.get("purpose") != EXPECTED_PURPOSE:
        raise CredentialError("purpose mismatch")

    iat, exp = payload.get("iat"), payload.get("exp")
    if type(iat) is not int or type(exp) is not int:
        raise CredentialError("iat/exp must be integer")
    current = int(time.time()) if now is None else int(now)
    if iat > current + CLOCK_SKEW_SEC:
        raise CredentialError("iat in the future")
    if exp <= current - CLOCK_SKEW_SEC:
        raise CredentialError("credential expired")
    if exp - iat > MAX_LIFETIME_SEC:
        raise CredentialError("lifetime exceeds 5 minutes")
    if exp <= iat:
        raise CredentialError("exp <= iat")

    role = payload.get("role")
    if role not in (OPERATOR_ROLES | APPROVER_ROLES):
        raise CredentialError(f"role not allowed: {role}")
    if expected_role is not None and role not in set(expected_role):
        raise CredentialError(f"role not permitted here: {role}")

    sub = payload.get("sub")
    if not isinstance(sub, str) or not sub.strip():
        raise CredentialError("sub missing")
    jti = payload.get("jti")
    if not isinstance(jti, str) or not jti.strip():
        raise CredentialError("jti missing")

    # 目标绑定（GPT 第四轮整改）：调用方给出期望值时必须精确匹配。
    # 生产 CLI 总是给出，因此无 worker_id / fault_event_id 或指向其他目标的凭证
    # 无法用于解除操作；低层单测不传期望值仍可只验 RS256 机制。
    worker_id = payload.get("worker_id")
    fault_event_id = payload.get("fault_event_id")
    if worker_id is not None and (not isinstance(worker_id, str) or not worker_id.strip()):
        raise CredentialError("worker_id claim invalid")
    if fault_event_id is not None and (not isinstance(fault_event_id, str) or not fault_event_id.strip()):
        raise CredentialError("fault_event_id claim invalid")
    if expected_worker_id is not None:
        if worker_id is None:
            raise CredentialError("worker_id claim missing")
        if worker_id != str(expected_worker_id):
            raise CredentialError("worker_id binding mismatch")
    if expected_fault_event_id is not None:
        if fault_event_id is None:
            raise CredentialError("fault_event_id claim missing")
        if fault_event_id != str(expected_fault_event_id):
            raise CredentialError("fault_event_id binding mismatch")

    return VerifiedIdentity(
        admin_id=sub, role=role, jti=jti, kid=kid,
        issued_at=iat, expires_at=exp,
        worker_id=worker_id, fault_event_id=fault_event_id)


def verify_clear_fault_pair(
    operator_token: str,
    approver_token: str,
    public_keys: dict[str, bytes],
    *,
    now: int | None = None,
    expected_worker_id: str | None = None,
    expected_fault_event_id: str | None = None,
) -> tuple[VerifiedIdentity, VerifiedIdentity]:
    """双人凭证验签：操作人∈{operator,super_admin}、审批人必须 super_admin、sub 不同。

    目标绑定期望值同时作用于两份凭证，杜绝一份绑定 A worker、另一份绑定 B worker
    的混合凭证通过双人校验。
    """
    operator = verify_clear_fault_credential(
        operator_token, public_keys, now=now, expected_role=OPERATOR_ROLES,
        expected_worker_id=expected_worker_id,
        expected_fault_event_id=expected_fault_event_id)
    approver = verify_clear_fault_credential(
        approver_token, public_keys, now=now, expected_role=APPROVER_ROLES,
        expected_worker_id=expected_worker_id,
        expected_fault_event_id=expected_fault_event_id)
    if operator.admin_id == approver.admin_id:
        raise CredentialError("operator and approver must be different admins")
    if operator.jti == approver.jti:
        raise CredentialError("operator and approver credentials must be distinct (jti)")
    return operator, approver


def generate_rsa_keypair() -> tuple[bytes, bytes]:
    """测试/密钥轮换用：生成 (private_pem, public_pem)。生产私钥只在会员服务器生成保存。"""
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    priv = key.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption())
    pub = key.public_key().public_bytes(
        serialization.Encoding.PEM,
        serialization.PublicFormat.SubjectPublicKeyInfo)
    return priv, pub


# ==================================================================
# 安全传递辅助：token 经 stdin / ACL 临时文件读入，绝不进 CLI argv、不记录原文
# ==================================================================

def read_credential_from_file(path: str) -> str:
    """从受 ACL 保护的临时文件读取单个 token。

    Windows 上尽力校验 ACL：若文件对 Everyone/Authenticated Users 等广泛组授予读权限，
    拒绝加载（fail-closed）。非 Windows 退化为仅检查文件权限位不让 other 读。
    token 读出后调用方不得打印/记录原文。
    """
    import os
    import stat

    if not path or not isinstance(path, str):
        raise CredentialError("credential file path required")
    if not os.path.isfile(path):
        raise CredentialError("credential file not found")
    st = os.stat(path)
    if os.name == "nt":
        try:
            _assert_windows_acl_restricted(path)
        except CredentialError:
            raise
        except Exception as exc:  # noqa: BLE001
            raise CredentialError(f"ACL check failed: {exc}") from exc
    else:
        # POSIX：拒绝 other 可读
        if st.st_mode & stat.S_IROTH:
            raise CredentialError("credential file is readable by others")
    with open(path, "r", encoding="ascii") as fh:
        token = fh.read().strip()
    if not token or token.count(".") != 2:
        raise CredentialError("credential file content is not a compact JWS")
    return token


# 广泛组 SID：Everyone / Authenticated Users / BUILTIN\Users（均用字符串，跨语言稳定）
_BROAD_SIDS = frozenset({"S-1-1-0", "S-1-5-11", "S-1-5-32-545"})


def _assert_windows_acl_restricted(path: str) -> None:
    """Windows ACL 校验：拒绝 Everyone / Authenticated Users / BUILTIN\\Users 被允许读取。

    依赖 pywin32（win32security）；不可用时 fail-closed（拒绝），不静默放行。
    """
    try:
        import win32security  # type: ignore
        import ntsecuritycon  # type: ignore
    except ImportError as exc:
        raise CredentialError("pywin32 required for ACL check on Windows") from exc
    sd = win32security.GetFileSecurity(path, win32security.DACL_SECURITY_INFORMATION)
    dacl = sd.GetSecurityDescriptorDacl()
    if dacl is None:
        raise CredentialError("credential file has no DACL")
    for i in range(dacl.GetAceCount()):
        ace = dacl.GetAce(i)
        ace_type = ace[1]
        if ace_type != ntsecuritycon.ACCESS_ALLOWED_ACE_TYPE:
            continue
        sid_str = win32security.ConvertSidToStringSid(ace[2])
        if sid_str in _BROAD_SIDS:
            raise CredentialError("credential file ACL too broad: " + sid_str)


def load_public_key_ring_from_file(path: str) -> dict[str, bytes]:
    """从 JSON 文件加载公钥环 {kid: PEM字符串}；用于密钥轮换（多 kid 并存）。"""
    import json
    import os

    if not path or not os.path.isfile(path):
        raise CredentialError("public key ring file not found")
    with open(path, "r", encoding="utf-8") as fh:
        data = json.load(fh)
    if not isinstance(data, dict) or not data:
        raise CredentialError("public key ring must be non-empty object")
    ring: dict[str, bytes] = {}
    for kid, pem in data.items():
        if not isinstance(kid, str) or not kid:
            raise CredentialError("invalid kid in key ring")
        if not isinstance(pem, str) or "PUBLIC KEY" not in pem:
            raise CredentialError(f"invalid PEM for kid={kid}")
        ring[kid] = pem.encode("ascii")
    return ring


def read_credential_from_stdin() -> str:
    """从 stdin 读取单个 token（一行）。调用方负责不回显/不记录。"""
    import sys

    line = sys.stdin.readline().strip()
    if not line or line.count(".") != 2:
        raise CredentialError("stdin did not provide a compact JWS")
    return line
