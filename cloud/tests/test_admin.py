"""V0.3 管理后台接口测试

管理员正流程测试需要环境变量：
    XCAT_TEST_ADMIN_EMAIL / XCAT_TEST_ADMIN_PASSWORD
未设置时自动跳过（不影响其他测试）。
"""
import os
import time

import httpx
import pytest

BASE = "http://127.0.0.1:8000"

ADMIN_EMAIL = os.environ.get("XCAT_TEST_ADMIN_EMAIL", "")
ADMIN_PASSWORD = os.environ.get("XCAT_TEST_ADMIN_PASSWORD", "")

TS = str(int(time.time()))
NORMAL_USER = {"email": f"n{TS}@test.com", "password": "test123456", "nickname": "普通用户"}

_admin_token_cache = ""


async def _login(email: str, password: str) -> str:
    async with httpx.AsyncClient(base_url=BASE, timeout=10) as c:
        r = await c.post("/api/auth/login", json={"email": email, "password": password})
        return r.json()["access_token"] if r.status_code == 200 else ""


async def _admin_token() -> str:
    global _admin_token_cache
    if not _admin_token_cache:
        token = await _login(ADMIN_EMAIL, ADMIN_PASSWORD)
        assert token, "管理员登录失败：请检查环境变量账号密码，或是否触发限流（等 60 秒重试）"
        _admin_token_cache = token
    return _admin_token_cache


async def test_01_admin_endpoints_require_login():
    async with httpx.AsyncClient(base_url=BASE, timeout=10) as c:
        for path in ["/api/admin/stats", "/api/admin/users", "/api/admin/orders"]:
            r = await c.get(path)
            assert r.status_code == 401, path


async def test_02_admin_endpoints_forbidden_for_normal_user():
    async with httpx.AsyncClient(base_url=BASE, timeout=10) as c:
        await c.post("/api/auth/register", json=NORMAL_USER)
    token = await _login(NORMAL_USER["email"], NORMAL_USER["password"])
    assert token, "普通用户登录失败"
    headers = {"Authorization": f"Bearer {token}"}
    async with httpx.AsyncClient(base_url=BASE, timeout=10, headers=headers) as c:
        for path in ["/api/admin/stats", "/api/admin/users", "/api/admin/orders"]:
            r = await c.get(path)
            assert r.status_code == 403, path


async def test_03_admin_page_served():
    async with httpx.AsyncClient(base_url=BASE, timeout=10) as c:
        r = await c.get("/admin")
        assert r.status_code == 200
        assert "XCAT" in r.text


need_admin = pytest.mark.skipif(
    not (ADMIN_EMAIL and ADMIN_PASSWORD),
    reason="未设置 XCAT_TEST_ADMIN_EMAIL / XCAT_TEST_ADMIN_PASSWORD，跳过管理员正流程",
)


@need_admin
async def test_04_admin_stats():
    token = await _admin_token()
    assert token, "管理员登录失败，请检查环境变量里的账号密码"
    async with httpx.AsyncClient(base_url=BASE, timeout=10,
                                 headers={"Authorization": f"Bearer {token}"}) as c:
        r = await c.get("/api/admin/stats")
        assert r.status_code == 200
        s = r.json()
        assert s["total_users"] >= 1
        assert "revenue_usdt" in s


@need_admin
async def test_05_admin_users_with_subscription():
    token = await _admin_token()
    async with httpx.AsyncClient(base_url=BASE, timeout=10,
                                 headers={"Authorization": f"Bearer {token}"}) as c:
        r = await c.get("/api/admin/users")
        assert r.status_code == 200
        users = r.json()
        assert len(users) >= 1
        assert "sub_status" in users[0]
        # 搜索功能
        r2 = await c.get("/api/admin/users", params={"keyword": NORMAL_USER["email"]})
        assert r2.status_code == 200
        assert any(u["email"] == NORMAL_USER["email"] for u in r2.json())


@need_admin
async def test_06_admin_grant_flow():
    token = await _admin_token()
    headers = {"Authorization": f"Bearer {token}"}
    async with httpx.AsyncClient(base_url=BASE, timeout=10, headers=headers) as c:
        plans = (await c.get("/api/plans")).json()
        assert plans, "套餐列表为空"
        plan_id = plans[0]["id"]

        r = await c.post("/api/admin/grant",
                         json={"email": NORMAL_USER["email"], "plan_id": plan_id, "note": "自动化测试"})
        assert r.status_code == 200
        assert r.json()["status"] == "active"

        # 用户列表里应能看到该用户订阅生效
        r2 = await c.get("/api/admin/users", params={"keyword": NORMAL_USER["email"]})
        row = next(u for u in r2.json() if u["email"] == NORMAL_USER["email"])
        assert row["sub_status"] == "active"
        assert row["days_remaining"] >= 29

        # 订单列表里应有一笔人工开通的已支付订单
        r3 = await c.get("/api/admin/orders", params={"status": "paid"})
        assert r3.status_code == 200
        assert any(o["user_email"] == NORMAL_USER["email"] for o in r3.json())


@need_admin
async def test_07_admin_audit_logs():
    token = await _admin_token()
    async with httpx.AsyncClient(base_url=BASE, timeout=10,
                                 headers={"Authorization": f"Bearer {token}"}) as c:
        r = await c.get("/api/admin/audit-logs")
        assert r.status_code == 200
        logs = r.json()
        assert any(l["action"] == "grant_subscription" for l in logs)
