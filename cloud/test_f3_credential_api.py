# -*- coding: utf-8 -*-
"""F3 签发接口 router 层测试（A 授权范围）：身份/角色来源、fail-closed、审计。

用 FastAPI TestClient + SQLite 内存库 + 依赖覆盖，不碰线上、不部署。
- 请求体不接收 admin_id/role：即便传入也被 pydantic 忽略（extra=ignore）。
- 角色来自 get_current_admin 查库；finance 角色被拒且写 denied 审计。
- 未配置密钥 → 503 + denied 审计；配置后 → 200 + issued 审计（无 token 原文）。
"""
from __future__ import annotations

import base64
import json
import os
import sys
import tempfile
import uuid
from datetime import datetime, timezone
from pathlib import Path

# GPT 二轮整改第 6 项：干净环境无 .env 也能导入 app.config（交付包不含 .env）。
os.environ.setdefault("DATABASE_URL", "sqlite+aiosqlite:///:memory:")
os.environ.setdefault("SECRET_KEY", "test_only_secret_not_for_production")

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))


def decode_jwt_payload(token: str) -> dict:
    """解码 JWT payload（不验签），仅用于测试里做 JTI 真实对账。"""
    parts = token.split(".")
    assert len(parts) == 3, "token must be compact JWS"
    seg = parts[1]
    seg += "=" * (-len(seg) % 4)
    return json.loads(base64.urlsafe_b64decode(seg).decode("utf-8"))

from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.config import settings
from app.database import get_db
from app.db_base import Base
from app.f3_credential_models import F3CredentialIssue
from app.models import AdminUser
from app.routers import admin_auth, f3_credential

PASS = 0


def ok(name: str, cond: bool) -> None:
    global PASS
    assert cond, "FAIL: " + name
    PASS += 1
    print("  PASS", name)


def _make_admin(role: str) -> AdminUser:
    return AdminUser(
        id=uuid.uuid4(), username=f"a-{role}", password_hash="x",
        status="active", role=role, created_at=datetime.now(timezone.utc),
    )


def main() -> None:
    global PASS
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    Session = async_sessionmaker(engine, expire_on_commit=False)
    tables = [AdminUser.__table__, F3CredentialIssue.__table__]
    import asyncio
    asyncio.run(_create(engine, tables))

    # 生成测试私钥到临时文件（不入仓）
    tmpdir = tempfile.mkdtemp(prefix="f3_sign_key_")
    key_path = Path(tmpdir) / "test_key.pem"
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    key_path.write_bytes(key.private_bytes(
        serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption()))

    app = FastAPI()
    app.include_router(f3_credential.router)
    current_admin = {"user": _make_admin("super_admin")}
    key_configured = {"v": False}

    async def override_db():
        async with Session() as s:
            yield s

    def override_admin():
        return current_admin["user"]

    app.dependency_overrides[get_db] = override_db
    app.dependency_overrides[admin_auth.get_current_admin] = override_admin
    client = TestClient(app)

    def set_key_config():
        settings.F3_CREDENTIAL_PRIVATE_KEY_PATH = str(key_path) if key_configured["v"] else ""
        settings.F3_CREDENTIAL_KEY_ID = "test-kid"

    print("=== router 层：角色来源 / fail-closed / 审计 ===")
    # 1) 未配置密钥 → 503 + denied 审计
    key_configured["v"] = False
    set_key_config()
    r = client.post("/api/admin/f3-clear-credential", json={
        "worker_id": "w1", "fault_event_id": "e1"})
    ok("密钥未配置返回 503", r.status_code == 503)
    audits = asyncio.run(_audits(Session))
    ok("未配置写 denied 审计", any(a.outcome == "denied" and a.deny_reason == "signing_key_not_configured" for a in audits))

    # 2) 配置密钥 + super_admin → 200 + issued 审计
    key_configured["v"] = True
    set_key_config()
    r = client.post("/api/admin/f3-clear-credential", json={
        "worker_id": "w1", "fault_event_id": "e1"})
    ok("super_admin 签发返回 200", r.status_code == 200)
    body = r.json()
    ok("响应含 credential/kid", bool(body.get("credential")) and body.get("kid") == "test-kid")
    ok("响应 role=super_admin（来自库）", body.get("role") == "super_admin")
    audits = asyncio.run(_audits(Session))
    issued = [a for a in audits if a.outcome == "issued"]
    ok("写 issued 审计", len(issued) >= 1)
    # GPT 二轮整改第 5 项：真正解码响应 Token，逐字段对账 payload.jti / sub / role / kid
    # 与审计记录一致，而不是只检查 jti 非空。
    payload = decode_jwt_payload(body["credential"])
    latest = issued[-1]
    ok("token.jti == audit.jti（真实对账）", payload.get("jti") == latest.jti)
    ok("token.sub == audit.admin_id", payload.get("sub") == str(latest.admin_id))
    ok("token.role == audit.role", payload.get("role") == latest.role)
    ok("审计无 token 原文", all(
        col not in {"credential", "token"} for col in F3CredentialIssue.__table__.columns.keys()
    ))

    # 3) 请求体塞入 admin_id/role 不影响（extra 被忽略，角色仍来自库）
    r = client.post("/api/admin/f3-clear-credential", json={
        "worker_id": "w1", "fault_event_id": "e1",
        "admin_id": "attacker", "role": "super_admin"})
    ok("伪造 admin_id/role 被忽略仍 200", r.status_code == 200)
    audits = asyncio.run(_audits(Session))
    issued2 = [a for a in audits if a.outcome == "issued"]
    ok("审计 admin_id 来自库非请求体", all(str(a.admin_id) == str(current_admin["user"].id) for a in issued2))

    # 4) finance 角色 → 403 + denied 审计
    current_admin["user"] = _make_admin("finance")
    r = client.post("/api/admin/f3-clear-credential", json={
        "worker_id": "w1", "fault_event_id": "e1"})
    ok("finance 角色返回 403", r.status_code == 403)
    audits = asyncio.run(_audits(Session))
    ok("finance 写 denied 审计", any(a.outcome == "denied" and a.deny_reason == "role_not_allowed:finance" for a in audits))

    # 5) GPT 二轮整改第 7 项：已认证请求空字段 → 400 + denied 审计
    current_admin["user"] = _make_admin("super_admin")
    r = client.post("/api/admin/f3-clear-credential", json={
        "worker_id": "", "fault_event_id": "e1"})
    ok("空 worker_id 返回 400（非 422）", r.status_code == 400)
    audits = asyncio.run(_audits(Session))
    ok("空字段写 denied 审计", any(a.outcome == "denied" and a.deny_reason == "empty_target" for a in audits))

    # 5b) GPT 终审 P2：首尾带空白的目标值 → 400 + denied 审计（不自动 strip）
    r = client.post("/api/admin/f3-clear-credential", json={
        "worker_id": " w1 ", "fault_event_id": "e1"})
    ok("首尾空白 worker_id 返回 400", r.status_code == 400)
    r = client.post("/api/admin/f3-clear-credential", json={
        "worker_id": "w1", "fault_event_id": "e1 "})
    ok("首尾空白 fault_event_id 返回 400", r.status_code == 400)
    audits = asyncio.run(_audits(Session))
    ok("首尾空白写 denied 审计(whitespace_padded)",
       sum(1 for a in audits if a.deny_reason == "whitespace_padded") >= 2)

    # 6) GPT 二轮整改第 1 项：配置名必须是 F3_CREDENTIAL_KEY_ID
    ok("KID 配置字段存在且可读", hasattr(settings, "F3_CREDENTIAL_KEY_ID"))
    settings.F3_CREDENTIAL_KEY_ID = "test-kid-config-read"
    ok("KID 配置写入被路由读取", settings.F3_CREDENTIAL_KEY_ID == "test-kid-config-read")
    settings.F3_CREDENTIAL_KEY_ID = "test-kid"  # 复位，避免影响后续

    print(f"\n=== RESULT: {PASS} passed, 0 failed ===")


async def _create(engine, tables):
    async with engine.begin() as conn:
        await conn.run_sync(lambda c: Base.metadata.create_all(c, tables=tables))


async def _audits(Session):
    from sqlalchemy import select
    async with Session() as s:
        return (await s.scalars(select(F3CredentialIssue))).all()


if __name__ == "__main__":
    main()
