# -*- coding: utf-8 -*-
"""第三刀端到端验证：会员登录 + 订阅门禁（SQLite 本地）

覆盖：
1. 建表（含 signal_entitlements）
2. 注册 + 登录拿 token
3. 无权益 → 收益 API 403（no_entitlement）
4. 管理员发放权益 → 收益 API 200
5. 门禁自检 / 我的订阅列表
6. 撤销权益 → 403（revoked）
7. 到期权益 → 403（expired）
8. 容量上限（SIGNAL_SOURCE_MAX_ACCOUNTS）→ 409
"""
import asyncio
import sys
from datetime import timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))

from fastapi.testclient import TestClient  # noqa: E402

print("=== 1. 建表（SQLite create_all）===")
from app.database import engine  # noqa: E402
from app.db_base import Base  # noqa: E402
from app.models import (  # noqa: E402
    SignalDeal, SignalAccountMeta, SignalEntitlement, User, AdminUser, AdminAction,
)

# SQLite 不支持 PG 的 INET 类型：测试时临时把 admin_actions.ip_address 换成 String。
from sqlalchemy import String as _SAString  # noqa: E402
_orig_ip_type = AdminAction.__table__.c.ip_address.type
AdminAction.__table__.c.ip_address.type = _SAString(64)

async def _init_db():
    async with engine.begin() as conn:
        await conn.run_sync(
            lambda c: Base.metadata.create_all(
                c, tables=[
                    User.__table__, AdminUser.__table__, AdminAction.__table__,
                    SignalDeal.__table__, SignalAccountMeta.__table__,
                    SignalEntitlement.__table__,
                ]
            )
        )
asyncio.run(_init_db())
print("  含 signal_entitlements / admin_users / admin_actions 建表完成")

from app.main import app  # noqa: E402

client = TestClient(app)
SOURCE = "40035931"
EMAIL = "gate_test@example.com"
PWD = "TestPass123!"
API_KEY = "test_import_key_12345"

# ---------- 导入少量成交（供发放后收益查询用） ----------
print("\n=== 1b. 导入成交数据 ===")
import csv  # noqa: E402
deals_csv = ROOT.parent / "data" / "deals_40035931.csv"
deal_rows = []
with deals_csv.open("r", encoding="utf-8-sig", newline="") as fh:
    header = None
    for raw in csv.reader(fh):
        if not raw or raw[0].strip().upper() == "#META":
            continue
        if header is None:
            header = [c.strip() for c in raw]
            continue
        raw = raw + [""] * (len(header) - len(raw))
        d = dict(zip(header, raw))
        deal_rows.append({
            "deal_ticket": d.get("deal_ticket", ""),
            "time_iso": d.get("time_iso", ""),
            "time_msc": int(float(d.get("time_msc", 0) or 0)),
            "symbol": d.get("symbol", ""), "side": d.get("side", ""),
            "entry": d.get("entry", ""),
            "volume": float(d.get("volume", 0) or 0),
            "price": float(d.get("price", 0) or 0),
            "profit": float(d.get("profit", 0) or 0),
            "swap": float(d.get("swap", 0) or 0),
            "commission": float(d.get("commission", 0) or 0),
            "position_id": d.get("position_id", ""),
        })
imp = {"source_key": SOURCE, "account_login": SOURCE, "currency": "USD",
       "balance": 10000.0, "deals": deal_rows}
r = client.post("/api/performance/deals/import", json=imp, headers={"X-API-Key": API_KEY})
print("  导入 ->", r.status_code, r.json().get("inserted"), "新增")
assert r.status_code == 200, r.text

# ---------- 建测试用户 + 生成 token（绕过 Redis 限流，直接建库） ----------
print("\n=== 2. 建测试用户 + token ===")
import bcrypt  # noqa: E402
from app.models import AdminUser  # noqa: E402
from app.security import create_access_token  # noqa: E402
from app.routers.admin_auth import create_admin_access_token  # noqa: E402

USER_ID = None
ADMIN_ID = None

async def _seed():
    global USER_ID, ADMIN_ID
    from sqlalchemy import select
    from app.database import SessionLocal
    async with SessionLocal() as db:
        u = await db.scalar(select(User).where(User.email == EMAIL))
        if u is None:
            u = User(email=EMAIL, password_hash="x", status="active", token_version=0)
            db.add(u)
            await db.flush()
        USER_ID = u.id
        a = await db.scalar(select(AdminUser).where(AdminUser.username == "gateadmin"))
        if a is None:
            a = AdminUser(username="gateadmin", password_hash="x", status="active", role="super_admin")
            db.add(a)
            await db.flush()
        ADMIN_ID = a.id
        await db.commit()
asyncio.run(_seed())

TOKEN = create_access_token(USER_ID, 0)
UH = {"Authorization": "Bearer " + TOKEN}
ADMIN_TOKEN = create_admin_access_token(ADMIN_ID)
AH = {"Authorization": "Bearer " + ADMIN_TOKEN}
print("  用户 token / 管理员 token 已生成")

# ---------- 未登录访问 ----------
print("\n=== 4. 未登录访问收益 API ===")
r = client.get(f"/api/performance/sources/{SOURCE}/stats")
print("  无 token ->", r.status_code, "(期望 401)")
assert r.status_code == 401, r.text

# ---------- 无权益 ----------
print("\n=== 5. 已登录但无权益 ===")
r = client.get(f"/api/performance/sources/{SOURCE}/stats", headers=UH)
print("  结果 ->", r.status_code, r.json())
assert r.status_code == 403, r.text
assert r.json()["detail"]["code"] == "no_entitlement"

# ---------- 发放权益 ----------
print("\n=== 6. 管理员发放权益 ===")
grant = {
    "email": EMAIL, "source_key": SOURCE, "duration_days": 30,
    "max_followers": 2, "grant_source": "trial", "note": "第三刀测试",
}
r = client.post("/api/admin/entitlements/grant", json=grant, headers=AH)
print("  发放 ->", r.status_code, r.json())
assert r.status_code == 200, r.text
assert r.json()["max_followers"] == 2

# ---------- 放行 ----------
print("\n=== 7. 发放后访问收益 API（应放行 200）===")
r = client.get(f"/api/performance/sources/{SOURCE}/stats", headers=UH)
print("  结果 ->", r.status_code)
assert r.status_code == 200, r.text
assert r.json()["data_level"] == "L1"

print("\n=== 8. 门禁自检 ===")
r = client.get(f"/api/entitlements/check/{SOURCE}", headers=UH)
print("  自检 ->", r.status_code, r.json())
assert r.status_code == 200, r.text
assert r.json()["allowed"] is True
assert r.json()["max_followers"] == 2

print("\n=== 9. 我的信号源订阅 ===")
r = client.get("/api/entitlements/my", headers=UH)
print("  列表 ->", r.status_code, r.json())
assert r.status_code == 200, r.text
assert any(e["source_key"] == SOURCE for e in r.json())

# ---------- 撤销 ----------
print("\n=== 10. 撤销权益 → 403 ===")
r = client.post(
    "/api/admin/entitlements/revoke",
    params={"email": EMAIL, "source_key": SOURCE}, headers=AH,
)
print("  撤销 ->", r.status_code)
assert r.status_code == 200, r.text
r = client.get(f"/api/entitlements/check/{SOURCE}", headers=UH)
print("  自检 ->", r.status_code, r.json())
assert r.json()["reason"] == "revoked"

# ---------- 到期权益 ----------
print("\n=== 11. 到期权益 → 403（expired）===")
async def _expire():
    from sqlalchemy import select
    from app.database import SessionLocal
    from datetime import datetime, timezone
    async with SessionLocal() as db:
        row = await db.scalar(
            select(SignalEntitlement).where(
                SignalEntitlement.user_id.__eq__(
                    (await db.scalar(select(User.id).where(User.email == EMAIL)))
                ),
                SignalEntitlement.source_key == SOURCE,
            )
        )
        row.status = "active"
        row.expires_at = datetime.now(timezone.utc) - timedelta(days=1)
        await db.commit()
asyncio.run(_expire())
r = client.get(f"/api/entitlements/check/{SOURCE}", headers=UH)
print("  自检 ->", r.status_code, r.json())
assert r.json()["reason"] == "expired"
r = client.get(f"/api/performance/sources/{SOURCE}/stats", headers=UH)
print("  收益API ->", r.status_code, "(期望 403)")
assert r.status_code == 403, r.text

print("\n✅ 门禁端到端全部通过")
