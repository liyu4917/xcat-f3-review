# -*- coding: utf-8 -*-
"""F3 故障解除专用凭证 · 服务端签发接口（独立 router，不改现有路由）。

- POST /api/admin/f3-clear-credential  签发一张 F3 专用凭证给当前登录管理员

安全设计（fail-closed）：
- 身份与角色只从 get_current_admin 会话 + 查库取（token 里的 sub/typ 已验签，
  admin 每次请求从 DB 加载，status/role 实时）。请求体绝不接收 admin_id/role。
- 私钥只在服务端（config.F3_CREDENTIAL_PRIVATE_KEY_PATH），未配置/密钥错误一律拒绝。
- jti=uuid4、exp=iat+300s、worker_id/fault_event_id 强制绑定。
- 每次签发与拒绝都写 append-only 审计（f3_credential_issues），不含 token 原文。
- 双人/双角色（两 sub 不同、审批人 super_admin）由 Worker 侧 pair 验签保证；
  本接口只签"当前登录者本人"那一张，运维需让两名管理员分别登录各签一张。
"""
from __future__ import annotations

import time
import uuid

from fastapi import APIRouter, Depends, HTTPException, Request
from pydantic import BaseModel, Field
from sqlalchemy.ext.asyncio import AsyncSession

from ..config import settings
from ..database import get_db
from ..f3_credential_models import F3CredentialIssue
from ..models import AdminUser
from ..services.f3_credential import (
    ALLOWED_ROLES,
    CredentialError,
    issue_clear_fault_credential,
    load_private_key_from_file,
)
from .admin_auth import get_current_admin

router = APIRouter(prefix="/api/admin", tags=["F3专用凭证签发"])


class F3CredentialRequest(BaseModel):
    # 不在 pydantic 层用 min_length=1：空字符串必须能进入路由，
    # 才能在已认证请求的上下文里写 denied 审计后拒绝（GPT 二轮整改第 7 项）。
    # max_length 仅用于限制异常超长输入，仍属参数校验（422，见交付说明审计边界）。
    worker_id: str = Field(default="", max_length=128)
    fault_event_id: str = Field(default="", max_length=128)


class F3CredentialResponse(BaseModel):
    credential: str
    kid: str
    expires_at: int
    role: str
    # 仅回显可审计字段，明确提示：此 token 是敏感凭证，调用方须安全传递。


def _client_ip(request: Request) -> str | None:
    forwarded = request.headers.get("x-forwarded-for")
    if forwarded:
        return forwarded.split(",")[0].strip()[:64]
    return request.client.host[:64] if request.client else None


async def _audit(
    db: AsyncSession,
    *,
    outcome: str,
    admin_id: uuid.UUID,
    role: str,
    worker_id: str | None,
    fault_event_id: str | None,
    jti: str | None,
    kid: str | None,
    issued_at_ms: int | None,
    expires_at_ms: int | None,
    deny_reason: str | None,
    ip_address: str | None,
) -> None:
    db.add(F3CredentialIssue(
        id=uuid.uuid4(),
        outcome=outcome,
        admin_id=admin_id,
        role=role,
        worker_id=worker_id,
        fault_event_id=fault_event_id,
        jti=jti,
        kid=kid,
        issued_at_ms=issued_at_ms,
        expires_at_ms=expires_at_ms,
        deny_reason=deny_reason,
        ip_address=ip_address,
    ))
    await db.commit()


@router.post("/f3-clear-credential", response_model=F3CredentialResponse)
async def issue_f3_clear_credential(
    data: F3CredentialRequest,
    request: Request,
    admin: AdminUser = Depends(get_current_admin),
    db: AsyncSession = Depends(get_db),
):
    # 角色必须来自查库得到的 AdminUser，且属于允许签发 F3 凭证的角色。
    role = admin.role
    ip = _client_ip(request)

    # GPT 二轮整改第 7 项：已进入路由的已认证请求，其目标字段为空也要留 denied 审计。
    # 用 strip() 判定"真空/纯空白"，与签发服务的 fail-closed 判定一致。
    if not str(data.worker_id).strip() or not str(data.fault_event_id).strip():
        await _audit(
            db, outcome="denied", admin_id=admin.id, role=role,
            worker_id=data.worker_id or None, fault_event_id=data.fault_event_id or None,
            jti=None, kid=None, issued_at_ms=None, expires_at_ms=None,
            deny_reason="empty_target", ip_address=ip,
        )
        raise HTTPException(status_code=400, detail="worker_id 与 fault_event_id 不得为空")

    # GPT 终审 P2：非空值若带首尾空白，直接拒绝而非自动 strip 规范化。
    # 避免凭证里绑定的 worker_id / fault_event_id 与 Worker 实际目标标识
    # 出现"看起来一样、字节不同"的精确匹配失败。拒绝前同样写 denied 审计。
    if (data.worker_id != data.worker_id.strip()
            or data.fault_event_id != data.fault_event_id.strip()):
        await _audit(
            db, outcome="denied", admin_id=admin.id, role=role,
            worker_id=data.worker_id or None, fault_event_id=data.fault_event_id or None,
            jti=None, kid=None, issued_at_ms=None, expires_at_ms=None,
            deny_reason="whitespace_padded", ip_address=ip,
        )
        raise HTTPException(status_code=400, detail="worker_id 与 fault_event_id 不得含首尾空白")

    if role not in ALLOWED_ROLES:
        await _audit(
            db, outcome="denied", admin_id=admin.id, role=role,
            worker_id=data.worker_id, fault_event_id=data.fault_event_id,
            jti=None, kid=None, issued_at_ms=None, expires_at_ms=None,
            deny_reason=f"role_not_allowed:{role}", ip_address=ip,
        )
        raise HTTPException(status_code=403, detail="当前管理员角色无权签发 F3 凭证")

    kid = settings.F3_CREDENTIAL_KEY_ID
    key_path = settings.F3_CREDENTIAL_PRIVATE_KEY_PATH
    if not str(kid).strip() or not str(key_path).strip():
        await _audit(
            db, outcome="denied", admin_id=admin.id, role=role,
            worker_id=data.worker_id, fault_event_id=data.fault_event_id,
            jti=None, kid=kid or None, issued_at_ms=None, expires_at_ms=None,
            deny_reason="signing_key_not_configured", ip_address=ip,
        )
        raise HTTPException(status_code=503, detail="F3 签发密钥未配置，拒绝签发（fail-closed）")

    try:
        key = load_private_key_from_file(key_path)
        token, meta = issue_clear_fault_credential(
            key,
            kid,
            str(admin.id),
            role,
            worker_id=data.worker_id,
            fault_event_id=data.fault_event_id,
            lifetime_sec=min(300, int(settings.F3_CREDENTIAL_TTL_SECONDS)),
        )
    except (CredentialError, OSError, ValueError) as exc:
        await _audit(
            db, outcome="denied", admin_id=admin.id, role=role,
            worker_id=data.worker_id, fault_event_id=data.fault_event_id,
            jti=None, kid=kid, issued_at_ms=None, expires_at_ms=None,
            deny_reason=f"sign_failed:{type(exc).__name__}", ip_address=ip,
        )
        raise HTTPException(status_code=503, detail=f"F3 凭证签发失败（fail-closed）：{exc}")

    await _audit(
        db, outcome="issued", admin_id=admin.id, role=role,
        worker_id=meta["worker_id"], fault_event_id=meta["fault_event_id"],
        jti=meta["jti"], kid=meta["kid"],
        issued_at_ms=int(meta["issued_at"] * 1000),
        expires_at_ms=int(meta["expires_at"] * 1000),
        deny_reason=None, ip_address=ip,
    )
    return F3CredentialResponse(
        credential=token,
        kid=meta["kid"],
        expires_at=meta["expires_at"],
        role=meta["role"],
    )
