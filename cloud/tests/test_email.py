"""V0.4 邮箱验证码 / 收款信息 / 用户页面测试

默认配置下 EMAIL_VERIFY_ENABLED=false：
- send-code 应返回 503（邮件服务未配置）
- register 不带 code 仍可注册（向后兼容）
服务器配置好 SMTP 并开启验证后，这里的用例需要相应更新。
"""
import time

import httpx

BASE = "http://127.0.0.1:8000"

TS = str(int(time.time()))


async def test_01_send_code_disabled_returns_503():
    async with httpx.AsyncClient(base_url=BASE, timeout=10) as c:
        r = await c.post("/api/auth/send-code", json={"email": f"sc{TS}@test.com"})
        assert r.status_code == 503
        assert "邮件服务未配置" in r.json()["detail"]


async def test_02_register_without_code_when_verify_disabled():
    async with httpx.AsyncClient(base_url=BASE, timeout=10) as c:
        r = await c.post("/api/auth/register", json={
            "email": f"sc{TS}@test.com",
            "password": "test123456",
            "nickname": "验证码测试",
        })
        assert r.status_code == 201


async def test_03_payment_info_public():
    async with httpx.AsyncClient(base_url=BASE, timeout=10) as c:
        r = await c.get("/api/payment-info")
        assert r.status_code == 200
        data = r.json()
        assert "usdt_address" in data
        assert "network" in data


async def test_04_user_page_served():
    async with httpx.AsyncClient(base_url=BASE, timeout=10) as c:
        r = await c.get("/user")
        assert r.status_code == 200
        assert "XCAT" in r.text
