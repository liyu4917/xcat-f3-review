from datetime import datetime
from decimal import Decimal
from typing import Literal
from uuid import UUID

from pydantic import BaseModel, EmailStr, Field, field_validator, model_validator


# ---------- 用户认证 ----------

class SendCodeRequest(BaseModel):
    email: EmailStr


class RegisterRequest(BaseModel):
    email: EmailStr
    password: str = Field(min_length=8, max_length=64)
    nickname: str | None = Field(default=None, max_length=50)
    code: str = Field(default="", max_length=10)  # 开启邮箱验证后必填

    @field_validator("password")
    @classmethod
    def password_fits_bcrypt(cls, value: str) -> str:
        if len(value.encode("utf-8")) > 72:
            raise ValueError("密码 UTF-8 编码后不能超过 72 字节")
        return value


class LoginRequest(BaseModel):
    email: EmailStr
    password: str


class ChangePasswordRequest(BaseModel):
    old_password: str
    new_password: str = Field(min_length=8, max_length=64)

    @field_validator("new_password")
    @classmethod
    def new_password_fits_bcrypt(cls, value: str) -> str:
        if len(value.encode("utf-8")) > 72:
            raise ValueError("新密码 UTF-8 编码后不能超过 72 字节")
        return value


class TokenResponse(BaseModel):
    access_token: str
    token_type: str = "bearer"


class UserOut(BaseModel):
    model_config = {"from_attributes": True}

    id: UUID
    email: EmailStr
    nickname: str | None = None
    created_at: datetime


# ---------- 套餐 / 订单 / 订阅 ----------

class PlanOut(BaseModel):
    model_config = {"from_attributes": True}

    id: int
    code: str
    name: str
    duration_days: int
    price_usdt: float
    quota_accounts: int
    quota_sources: int
    quota_devices: int
    is_listed: bool


class PlanCreateRequest(BaseModel):
    code: str = Field(min_length=2, max_length=64)
    name: str = Field(min_length=1, max_length=128)
    duration_days: int = Field(gt=0)
    price_usdt: Decimal = Field(ge=0, max_digits=18, decimal_places=2)
    quota_accounts: int = Field(default=0, ge=0)
    quota_sources: int = Field(default=0, ge=0)
    quota_devices: int = Field(default=0, ge=0)
    is_listed: bool = False

    @field_validator("code")
    @classmethod
    def normalize_code(cls, value: str) -> str:
        value = value.strip().lower()
        if not value:
            raise ValueError("套餐代码不能为空")
        return value

    @field_validator("name")
    @classmethod
    def normalize_name(cls, value: str) -> str:
        value = value.strip()
        if not value:
            raise ValueError("套餐名称不能为空")
        return value


class PlanUpdateRequest(BaseModel):
    name: str | None = Field(default=None, min_length=1, max_length=128)
    duration_days: int | None = Field(default=None, gt=0)
    price_usdt: Decimal | None = Field(default=None, ge=0, max_digits=18, decimal_places=2)
    quota_accounts: int | None = Field(default=None, ge=0)
    quota_sources: int | None = Field(default=None, ge=0)
    quota_devices: int | None = Field(default=None, ge=0)
    is_listed: bool | None = None

    @model_validator(mode="after")
    def require_change(self):
        if not self.model_fields_set:
            raise ValueError("至少提供一个需要修改的套餐字段")
        return self


class OrderCreate(BaseModel):
    plan_id: int


class OrderOut(BaseModel):
    model_config = {"from_attributes": True}

    id: UUID
    order_no: str
    order_type: str
    plan_id: int | None = None
    plan_name: str = ""
    price_usdt: float
    status: str
    note: str | None = None
    created_at: datetime
    paid_at: datetime | None = None


class OrderPaymentOut(BaseModel):
    """Owner-only, watch-only payment details for one order."""

    order_id: UUID
    order_no: str
    intent_id: UUID
    receive_address: str
    chain_id: int
    network_name: str
    token_symbol: str
    token_contract: str
    token_decimals: int
    expected_amount_atomic: str
    expected_amount: str
    expires_at: datetime
    payment_status: str
    required_confirmations: int
    current_confirmations: int


class SubscriptionOut(BaseModel):
    plan_name: str
    started_at: datetime
    expires_at: datetime
    status: str
    days_remaining: int


# ---------- 第三刀：用户×信号源订阅权益 ----------

class EntitlementGrantRequest(BaseModel):
    """管理员/支付回调发放信号源权益。"""
    email: EmailStr
    source_key: str = Field(min_length=1, max_length=64)
    duration_days: int = Field(gt=0, le=3650)
    max_followers: int = Field(default=1, ge=1, le=100)
    grant_source: Literal["manual", "payment", "trial"] = "manual"
    note: str = Field(default="", max_length=200)
    source_order_id: UUID | None = None
    extend_from_expiry: bool = True  # 续费叠加；False 则从现在起算


class EntitlementOut(BaseModel):
    source_key: str
    max_followers: int
    status: str
    grant_source: str
    started_at: datetime
    expires_at: datetime
    days_remaining: int
    note: str | None = None


class AccessCheckOut(BaseModel):
    """门禁自检结果（供收益页/客户端查询某信号源是否可访问）。"""
    source_key: str
    allowed: bool
    reason: str
    max_followers: int = 0
    days_remaining: int = 0
    grace: bool = False


# ---------- 管理后台 ----------

class GrantRequest(BaseModel):
    email: EmailStr
    plan_id: int
    note: str = Field(default="", max_length=200)


class AdminUserOut(BaseModel):
    model_config = {"from_attributes": True}

    id: UUID
    email: EmailStr
    nickname: str
    is_admin: bool
    is_active: bool
    created_at: datetime


class AdminUserDetail(BaseModel):
    """用户列表行：基本信息 + 订阅状态"""

    id: UUID
    email: EmailStr
    nickname: str
    is_admin: bool
    is_active: bool
    created_at: datetime
    sub_status: str = "none"
    sub_plan_name: str = ""
    sub_expires_at: datetime | None = None
    days_remaining: int = 0


class AdminOrderOut(BaseModel):
    id: UUID
    order_no: str
    order_type: str
    user_email: str
    plan_name: str
    price_usdt: float
    status: str
    note: str
    created_at: datetime
    paid_at: datetime | None = None


class StatsOut(BaseModel):
    total_users: int
    total_orders: int
    paid_orders: int
    active_subscriptions: int
    revenue_usdt: float


class AuditLogOut(BaseModel):
    model_config = {"from_attributes": True}

    id: int
    admin_id: int
    action: str
    target: str
    detail: str
    ip: str
    created_at: datetime


# ---------- 独立管理后台认证 ----------

class AdminLoginRequest(BaseModel):
    username: str = Field(min_length=1, max_length=64)
    password: str = Field(min_length=1, max_length=128)


class AdminMeOut(BaseModel):
    model_config = {"from_attributes": True}

    id: UUID
    username: str
    role: str
    created_at: datetime


class AdminActionOut(BaseModel):
    model_config = {"from_attributes": True}

    id: UUID
    admin_id: UUID
    action_type: str
    target_type: str | None = None
    target_id: UUID | None = None
    payload: dict | None = None
    created_at: datetime
    ip_address: str | None = None


class AdminCreateRequest(BaseModel):
    username: str = Field(min_length=1, max_length=64)
    password: str = Field(min_length=12, max_length=64)
    role: Literal["super_admin", "operator", "finance"]

    @field_validator("username")
    @classmethod
    def normalize_username(cls, value: str) -> str:
        normalized = value.strip().lower()
        if not normalized:
            raise ValueError("管理员用户名不能为空")
        return normalized

    @field_validator("password")
    @classmethod
    def password_fits_bcrypt(cls, value: str) -> str:
        if len(value.encode("utf-8")) > 72:
            raise ValueError("管理员密码 UTF-8 编码后不能超过 72 字节")
        return value


class AdminUpdateRequest(BaseModel):
    role: Literal["super_admin", "operator", "finance"] | None = None
    status: Literal["active", "disabled"] | None = None

    @model_validator(mode="after")
    def require_change(self):
        if self.role is None and self.status is None:
            raise ValueError("至少提供 role 或 status 中的一项")
        return self


class AdminChangePasswordRequest(BaseModel):
    old_password: str = Field(min_length=1, max_length=128)
    new_password: str = Field(min_length=12, max_length=64)

    @field_validator("new_password")
    @classmethod
    def password_fits_bcrypt(cls, value: str) -> str:
        if len(value.encode("utf-8")) > 72:
            raise ValueError("管理员密码 UTF-8 编码后不能超过 72 字节")
        return value



class DeepReorgResolutionRequest(BaseModel):
    """Explicit super-admin attestation for a previously paused BSC chain."""

    pause_event_id: int = Field(gt=0)
    common_ancestor_block: int = Field(ge=0)
    common_ancestor_hash: str = Field(pattern=r"^0x[a-fA-F0-9]{64}$")
    verified_head_block: int = Field(ge=0)
    verified_head_hash: str = Field(pattern=r"^0x[a-fA-F0-9]{64}$")
    resolution_reason: str = Field(min_length=20, max_length=1000)
    evidence_reference: str = Field(min_length=3, max_length=512)

    @model_validator(mode="after")
    def validate_resolution_evidence(self):
        self.resolution_reason = self.resolution_reason.strip()
        self.evidence_reference = self.evidence_reference.strip()
        if len(self.resolution_reason) < 20:
            raise ValueError("resolution_reason must contain at least 20 non-space characters")
        if not self.evidence_reference:
            raise ValueError("evidence_reference is required")
        if self.verified_head_block < self.common_ancestor_block:
            raise ValueError("verified_head_block must be >= common_ancestor_block")
        return self
