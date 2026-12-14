"""XCAT 会员系统自动化测试（对着本机正在运行的服务测）

运行方法：
    cd /root/xcat-cloud && source .venv/bin/activate && pytest -v

注意：测试最后有限流用例，一分钟内重复跑整套测试可能被限流（429），
      等 1 分钟再跑即可。
"""

import time

import httpx

BASE = "http://127.0.0.1:8000"
EMAIL = f"t{int(time.time())}@test.com"
PASSWORD = "testpass123"
NEW_PASSWORD = "testpass456"
_state: dict = {}


def client():
    return httpx.AsyncClient(base_url=BASE, timeout=10)


def auth():
    return {"Authorization": f"Bearer {_state['token']}"}


async def test_01_health():
    async with client() as c:
        r = await c.get("/health")
    assert r.status_code == 200
    assert r.json()["status"] == "ok"


async def test_02_register():
    async with client() as c:
        r = await c.post("/api/auth/register",
                         json={"email": EMAIL, "password": PASSWORD, "nickname": "测试"})
    assert r.status_code == 201, r.text
    assert r.json()["email"] == EMAIL


async def test_03_register_duplicate():
    async with client() as c:
        r = await c.post("/api/auth/register",
                         json={"email": EMAIL, "password": PASSWORD})
    assert r.status_code == 400


async def test_04_register_weak_password():
    async with client() as c:
        r = await c.post("/api/auth/register",
                         json={"email": f"w{EMAIL}", "password": "short"})
    assert r.status_code == 422


async def test_05_login_wrong_password():
    async with client() as c:
        r = await c.post("/api/auth/login",
                         json={"email": EMAIL, "password": "wrongpassword"})
    assert r.status_code == 401


async def test_06_login_ok():
    async with client() as c:
        r = await c.post("/api/auth/login",
                         json={"email": EMAIL, "password": PASSWORD})
    assert r.status_code == 200, r.text
    _state["token"] = r.json()["access_token"]


async def test_07_me():
    async with client() as c:
        r = await c.get("/api/auth/me", headers=auth())
    assert r.status_code == 200
    assert r.json()["email"] == EMAIL


async def test_08_me_no_token():
    async with client() as c:
        r = await c.get("/api/auth/me")
    assert r.status_code == 401


async def test_09_admin_forbidden_for_normal_user():
    async with client() as c:
        r = await c.get("/api/admin/users", headers=auth())
    assert r.status_code == 403


async def test_10_plans():
    async with client() as c:
        r = await c.get("/api/plans")
    assert r.status_code == 200
    assert len(r.json()) >= 3


async def test_11_create_order():
    async with client() as c:
        r = await c.post("/api/orders", headers=auth(), json={"plan_id": 1})
    assert r.status_code == 201, r.text
    assert r.json()["status"] == "pending"


async def test_12_subscription_none():
    async with client() as c:
        r = await c.get("/api/subscription/my", headers=auth())
    assert r.status_code == 404


async def test_13_change_password_invalidates_old_token():
    async with client() as c:
        r = await c.post("/api/auth/change-password", headers=auth(),
                         json={"old_password": PASSWORD, "new_password": NEW_PASSWORD})
        assert r.status_code == 200, r.text
        # 旧 token 立即失效
        r2 = await c.get("/api/auth/me", headers=auth())
        assert r2.status_code == 401
        # 新密码可以登录
        r3 = await c.post("/api/auth/login",
                          json={"email": EMAIL, "password": NEW_PASSWORD})
        assert r3.status_code == 200
        _state["token"] = r3.json()["access_token"]


async def test_14_rate_limit_login():
    # 连续 11 次错误密码登录，应该触发 429 限流
    codes = []
    async with client() as c:
        for _ in range(11):
            r = await c.post("/api/auth/login",
                             json={"email": EMAIL, "password": "badpassword1"})
            codes.append(r.status_code)
    assert 429 in codes, f"未触发限流: {codes}"
