import secrets

from fastapi import APIRouter, Depends, HTTPException
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from ..config import settings
from ..database import get_db
from ..emailer import send_mail
from ..models import User
from ..ratelimit import get_redis, limit
from ..schemas import (
    ChangePasswordRequest,
    LoginRequest,
    RegisterRequest,
    SendCodeRequest,
    TokenResponse,
    UserOut,
)
from ..security import (
    create_access_token,
    decode_access_token,
    hash_password,
    verify_password,
)

router = APIRouter(prefix="/api/auth", tags=["用户认证"])
bearer = HTTPBearer(auto_error=False)


async def get_current_user(
    credentials: HTTPAuthorizationCredentials | None = Depends(bearer),
    db: AsyncSession = Depends(get_db),
) -> User:
    if credentials is None:
        raise HTTPException(status_code=401, detail="未登录")

    decoded = decode_access_token(credentials.credentials)
    if decoded is None:
        raise HTTPException(status_code=401, detail="登录已过期，请重新登录")

    user_id, token_version = decoded
    user = await db.get(User, user_id)
    if user is None or user.status != "active":
        raise HTTPException(status_code=401, detail="用户不存在或已禁用")
    if token_version != user.token_version:
        raise HTTPException(status_code=401, detail="登录状态已失效，请重新登录")
    return user


async def get_current_user_optional(
    credentials: HTTPAuthorizationCredentials | None = Depends(bearer),
    db: AsyncSession = Depends(get_db),
) -> User | None:
    """与 get_current_user 同逻辑，但未登录返回 None 而非 401。供公开列表页判断"我已订阅"用。"""
    if credentials is None:
        return None
    decoded = decode_access_token(credentials.credentials)
    if decoded is None:
        return None
    user_id, token_version = decoded
    user = await db.get(User, user_id)
    if user is None or user.status != "active" or token_version != user.token_version:
        return None
    return user


@router.post(
    "/send-code",
    summary="发送注册验证码",
    dependencies=[Depends(limit("sendcode", max_times=3, window_sec=60))],
)
async def send_code(data: SendCodeRequest, db: AsyncSession = Depends(get_db)):
    if not settings.EMAIL_VERIFY_ENABLED or not settings.SMTP_USER:
        raise HTTPException(status_code=503, detail="邮件服务未配置")
    normalized_email = str(data.email).lower()
    exists = await db.scalar(select(User.id).where(User.email == normalized_email))
    if exists:
        raise HTTPException(status_code=400, detail="该邮箱已被注册")

    r = get_redis()
    if await r.exists(f"emailcd:{normalized_email}"):
        raise HTTPException(status_code=429, detail="发送太频繁，请 60 秒后再试")

    code = f"{secrets.randbelow(1000000):06d}"
    await r.set(f"emailcode:{normalized_email}", code, ex=600)
    await r.set(f"emailcd:{normalized_email}", "1", ex=60)
    try:
        await send_mail(
            normalized_email,
            "XCAT 注册验证码",
            f"您的验证码是：{code}（10 分钟内有效）。\n\n如果不是您本人的操作，请忽略这封邮件。",
        )
    except Exception:
        await r.delete(f"emailcode:{normalized_email}")
        await r.delete(f"emailcd:{normalized_email}")
        raise HTTPException(status_code=502, detail="邮件发送失败，请稍后再试")
    return {"message": "验证码已发送，请查收邮件（10 分钟内有效）"}


@router.post(
    "/register",
    response_model=UserOut,
    status_code=201,
    summary="注册",
    dependencies=[Depends(limit("register", max_times=5, window_sec=60))],
)
async def register(data: RegisterRequest, db: AsyncSession = Depends(get_db)):
    normalized_email = str(data.email).lower()
    if settings.EMAIL_VERIFY_ENABLED:
        if not data.code:
            raise HTTPException(status_code=400, detail="请填写邮箱验证码")
        r = get_redis()
        stored = await r.get(f"emailcode:{normalized_email}")
        if stored is None or stored != data.code.strip():
            raise HTTPException(status_code=400, detail="验证码错误或已过期")

    exists = await db.scalar(select(User.id).where(User.email == normalized_email))
    if exists:
        raise HTTPException(status_code=409, detail="该邮箱已被注册")

    user = User(
        email=normalized_email,
        password_hash=hash_password(data.password),
        nickname=(data.nickname.strip() or None) if data.nickname else None,
        status="active",
        token_version=0,
    )
    db.add(user)
    try:
        await db.commit()
    except IntegrityError:
        await db.rollback()
        raise HTTPException(status_code=409, detail="该邮箱已被注册")

    if settings.EMAIL_VERIFY_ENABLED:
        await r.delete(f"emailcode:{normalized_email}")
    await db.refresh(user)
    return user


@router.post(
    "/login",
    response_model=TokenResponse,
    summary="登录",
    dependencies=[Depends(limit("login", max_times=10, window_sec=60))],
)
async def login(data: LoginRequest, db: AsyncSession = Depends(get_db)):
    normalized_email = str(data.email).lower()
    user = await db.scalar(select(User).where(User.email == normalized_email))
    if (
        user is None
        or user.status != "active"
        or not verify_password(data.password, user.password_hash)
    ):
        raise HTTPException(status_code=401, detail="邮箱或密码错误")
    return TokenResponse(
        access_token=create_access_token(user.id, user.token_version)
    )


@router.post("/change-password", summary="修改密码（改完所有旧登录立即失效）")
async def change_password(
    data: ChangePasswordRequest,
    user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    if not verify_password(data.old_password, user.password_hash):
        raise HTTPException(status_code=400, detail="原密码错误")
    user.password_hash = hash_password(data.new_password)
    user.token_version += 1
    await db.commit()
    return {"detail": "密码已修改，所有旧登录已失效，请用新密码重新登录"}


@router.get("/me", response_model=UserOut, summary="查看我的资料")
async def me(user: User = Depends(get_current_user)):
    return user
