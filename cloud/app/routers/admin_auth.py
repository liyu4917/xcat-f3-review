"""Independent authentication for XCAT back-office identities."""
from datetime import datetime, timedelta, timezone
import time
from uuid import UUID

import jwt
from fastapi import APIRouter, Depends, HTTPException, Request
from sqlalchemy.exc import IntegrityError
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import AsyncSession

from ..config import settings
from ..database import get_db
from ..models import AdminAction, AdminUser
from ..ratelimit import limit
from ..schemas import AdminChangePasswordRequest, AdminCreateRequest, AdminLoginRequest, AdminMeOut, AdminUpdateRequest, TokenResponse
from ..security import hash_password, verify_password

router = APIRouter(prefix="/api/admin-auth", tags=["管理后台认证"])
bearer = HTTPBearer(auto_error=False)

ADMIN_ROLES = frozenset({"super_admin", "operator", "finance"})

# Least-privilege route policy. Role is always loaded from the database per request.
ADMIN_ROUTE_ROLE_POLICY = {
    "stats": frozenset({"super_admin", "finance"}),
    "users": frozenset({"super_admin", "operator"}),
    "orders": frozenset({"super_admin", "finance"}),
    "audit_logs": frozenset({"super_admin"}),
    "grant_subscription": frozenset({"super_admin", "operator"}),
    "manage_admins": frozenset({"super_admin"}),
    "manage_plans": frozenset({"super_admin"}),
}


def create_admin_access_token(admin_id: UUID) -> str:
    if not isinstance(admin_id, UUID):
        raise TypeError("admin_id must be UUID")
    now = datetime.now(timezone.utc)
    payload = {
        "sub": str(admin_id),
        "typ": "admin",
        "iat": now,
        "iat_ns": time.time_ns(),
        "exp": now + timedelta(minutes=settings.ADMIN_ACCESS_TOKEN_EXPIRE_MINUTES),
    }
    return jwt.encode(payload, settings.SECRET_KEY, algorithm=settings.ALGORITHM)


def decode_admin_token_claims(token: str) -> tuple[UUID, int] | None:
    try:
        payload = jwt.decode(
            token, settings.SECRET_KEY, algorithms=[settings.ALGORITHM]
        )
        if payload.get("typ") != "admin":
            return None
        admin_id = UUID(payload["sub"])
        issued_at_ns = payload["iat_ns"]
        if type(issued_at_ns) is not int or issued_at_ns < 0:
            return None
        return admin_id, issued_at_ns
    except (jwt.PyJWTError, KeyError, TypeError, ValueError):
        return None


def decode_admin_access_token(token: str) -> UUID | None:
    claims = decode_admin_token_claims(token)
    return claims[0] if claims is not None else None


async def get_current_admin(
    credentials: HTTPAuthorizationCredentials | None = Depends(bearer),
    db: AsyncSession = Depends(get_db),
) -> AdminUser:
    if credentials is None:
        raise HTTPException(status_code=401, detail="管理员未登录")
    claims = decode_admin_token_claims(credentials.credentials)
    if claims is None:
        raise HTTPException(status_code=401, detail="管理员登录已过期，请重新登录")
    admin_id, issued_at_ns = claims
    admin = await db.get(AdminUser, admin_id)
    if admin is None or admin.status != "active":
        raise HTTPException(status_code=401, detail="管理员账号不存在或已禁用")
    if admin.role not in ADMIN_ROLES:
        raise HTTPException(status_code=403, detail="管理员角色无效")
    last_password_change = await db.scalar(
        select(AdminAction)
        .where(
            AdminAction.admin_id == admin.id,
            AdminAction.action_type == "admin_password_changed",
        )
        .order_by(AdminAction.created_at.desc())
        .limit(1)
    )
    changed_at_ns = (
        (last_password_change.payload or {}).get("password_changed_at_ns", 0)
        if last_password_change is not None
        else 0
    )
    if issued_at_ns <= changed_at_ns:
        raise HTTPException(status_code=401, detail="管理员密码已变更，请重新登录")
    return admin


def require_roles(*allowed_roles: str):
    if not allowed_roles or not set(allowed_roles).issubset(ADMIN_ROLES):
        raise ValueError("require_roles needs one or more valid admin roles")

    async def _require_admin_role(
        admin: AdminUser = Depends(get_current_admin),
    ) -> AdminUser:
        if admin.role not in allowed_roles:
            raise HTTPException(status_code=403, detail="当前管理员角色无权执行此操作")
        return admin

    return _require_admin_role


@router.post(
    "/login",
    response_model=TokenResponse,
    summary="管理员独立登录",
    dependencies=[Depends(limit("admin_login", max_times=5, window_sec=60))],
)
async def admin_login(
    data: AdminLoginRequest,
    request: Request,
    db: AsyncSession = Depends(get_db),
):
    username = data.username.strip().lower()
    admin = await db.scalar(
        select(AdminUser).where(AdminUser.username == username)
    )
    if (
        admin is None
        or admin.status != "active"
        or not verify_password(data.password, admin.password_hash)
    ):
        raise HTTPException(status_code=401, detail="管理员账号或密码错误")
    db.add(
        AdminAction(
            admin_id=admin.id,
            action_type="admin_login",
            payload={"username": admin.username},
            ip_address=request.client.host if request.client else None,
        )
    )
    await db.commit()
    return TokenResponse(access_token=create_admin_access_token(admin.id))


@router.get("/me", response_model=AdminMeOut, summary="当前管理员资料")
async def admin_me(admin: AdminUser = Depends(get_current_admin)):
    return admin



@router.get("/admins", response_model=list[AdminMeOut], summary="管理员账号列表")
async def list_admins(
    admin: AdminUser = Depends(require_roles(*ADMIN_ROUTE_ROLE_POLICY["manage_admins"])),
    db: AsyncSession = Depends(get_db),
):
    rows = await db.scalars(select(AdminUser).order_by(AdminUser.created_at, AdminUser.username))
    return list(rows)


@router.post("/admins", response_model=AdminMeOut, status_code=201, summary="创建管理员账号")
async def create_admin(
    data: AdminCreateRequest,
    request: Request,
    admin: AdminUser = Depends(require_roles(*ADMIN_ROUTE_ROLE_POLICY["manage_admins"])),
    db: AsyncSession = Depends(get_db),
):
    username = data.username
    existing = await db.scalar(select(AdminUser.id).where(AdminUser.username == username))
    if existing is not None:
        raise HTTPException(status_code=409, detail="管理员用户名已存在")

    created = AdminUser(
        username=username,
        password_hash=hash_password(data.password),
        status="active",
        role=data.role,
    )
    db.add(created)
    try:
        await db.flush()
        db.add(
            AdminAction(
                admin_id=admin.id,
                action_type="admin_create",
                target_type="admin_user",
                target_id=created.id,
                payload={"username": username, "role": data.role},
                ip_address=request.client.host if request.client else None,
            )
        )
        await db.commit()
    except IntegrityError:
        await db.rollback()
        raise HTTPException(status_code=409, detail="管理员用户名已存在")
    await db.refresh(created)
    return created


@router.patch("/admins/{admin_id}", response_model=AdminMeOut, summary="修改管理员角色或状态")
async def update_admin(
    admin_id: UUID,
    data: AdminUpdateRequest,
    request: Request,
    admin: AdminUser = Depends(require_roles(*ADMIN_ROUTE_ROLE_POLICY["manage_admins"])),
    db: AsyncSession = Depends(get_db),
):
    if admin_id == admin.id and (
        data.status == "disabled" or (data.role is not None and data.role != "super_admin")
    ):
        raise HTTPException(status_code=400, detail="不能在当前会话中停用或降级自己")

    # Serialize super-admin demotion/disable checks to prevent concurrent lockout.
    await db.execute(text("SELECT pg_advisory_xact_lock(731942610285)"))
    target = await db.scalar(
        select(AdminUser).where(AdminUser.id == admin_id).with_for_update()
    )
    if target is None:
        raise HTTPException(status_code=404, detail="管理员账号不存在")

    next_role = data.role if data.role is not None else target.role
    next_status = data.status if data.status is not None else target.status
    removes_active_super_admin = (
        target.role == "super_admin"
        and target.status == "active"
        and (next_role != "super_admin" or next_status != "active")
    )
    if removes_active_super_admin:
        active_super_admins = await db.scalar(
            select(func.count(AdminUser.id)).where(
                AdminUser.role == "super_admin",
                AdminUser.status == "active",
            )
        )
        if (active_super_admins or 0) <= 1:
            await db.rollback()
            raise HTTPException(status_code=409, detail="必须至少保留一名启用中的超级管理员")

    target.role = next_role
    target.status = next_status
    db.add(
        AdminAction(
            admin_id=admin.id,
            action_type="admin_update",
            target_type="admin_user",
            target_id=target.id,
            payload={"username": target.username, "role": next_role, "status": next_status},
            ip_address=request.client.host if request.client else None,
        )
    )
    await db.commit()
    await db.refresh(target)
    return target



@router.post("/change-password", summary="修改管理员密码并撤销旧会话")
async def change_admin_password(
    data: AdminChangePasswordRequest,
    request: Request,
    admin: AdminUser = Depends(get_current_admin),
    db: AsyncSession = Depends(get_db),
):
    if not verify_password(data.old_password, admin.password_hash):
        raise HTTPException(status_code=400, detail="原管理员密码错误")
    changed_at_ns = time.time_ns()
    admin.password_hash = hash_password(data.new_password)
    db.add(
        AdminAction(
            admin_id=admin.id,
            action_type="admin_password_changed",
            payload={"username": admin.username, "password_changed_at_ns": changed_at_ns},
            ip_address=request.client.host if request.client else None,
        )
    )
    await db.commit()
    return {"detail": "管理员密码已修改，请重新登录；旧登录令牌已失效"}
