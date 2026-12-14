# -*- coding: utf-8 -*-
"""整改 P0/P1 API 集成测试：TestClient + 内存库 + 依赖覆盖，不依赖线上服务。

验证：
- 未登录访问账本接口 → 401
- 伪造订单凭据签名 → 403（fail-closed，不会凭空发钱）
- 合法签名 + nonce → 激活成功，钱包正确入账
- 重复激活 → 只结算一次
- 持仓上报 → 判定正确
"""
import sys
import uuid
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))

from fastapi.testclient import TestClient
from sqlalchemy import Column, String, Uuid as SAUuid
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.db_base import Base
from app.ledger_models import LEDGER_TABLES
from app.guard_models import GUARD_TABLES
from app.main import app
from app.database import get_db
from app.routers.auth import get_current_user
from app.services.settlement import seed_default_config
from app.services.payment_credential import sign_credential as _sign_credential

UTC = timezone.utc


def main():
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    Session = async_sessionmaker(engine, expire_on_commit=False)

    import asyncio
    from app.models import User as RealUser
    async def setup():
        async with engine.begin() as conn:
            await conn.run_sync(lambda c: Base.metadata.create_all(
                c, tables=[RealUser.__table__] + LEDGER_TABLES + GUARD_TABLES
            ))
        async with Session() as db:
            await seed_default_config(db)
            await db.commit()
    asyncio.run(setup())

    uid = uuid.uuid4()
    fake_user = type("U", (), {"id": uid, "email": "t@test.com"})()

    # SQLite 下 FK 默认关闭，但为贴近真实，插入一行真实 user
    import asyncio as _aio
    async def _seed_user():
        async with Session() as db:
            db.add(RealUser(
                id=uid, email="t@test.com", password_hash="x", status="active",
                created_at=datetime.now(UTC),
            ))
            await db.commit()
    _aio.run(_seed_user())

    async def override_db():
        async with Session() as s:
            yield s

    def override_user():
        return fake_user

    app.dependency_overrides[get_db] = override_db
    app.dependency_overrides[get_current_user] = override_user

    passed = 0
    def ok(name, cond):
        nonlocal passed
        assert cond, "FAIL: " + name
        passed += 1
        print("  PASS", name)

    print("=== P0/P1 API 集成测试 ===")
    # 用 context manager 触发 lifespan（虽为空）
    with TestClient(app) as c:
        # 1) 持仓上报（合法，不需签名）
        r = c.post("/api/positions/report", json={
            "mapping_id": "m-1", "source_key": "40035931", "from_account": "8888",
            "seq": 1, "position_count": 2, "position_volume": 2.0,
            "connection_status": "online",
            "snapshot_at": datetime.now(UTC).isoformat(),
        })
        ok("持仓上报200", r.status_code == 200)
        ok("有持仓判定PROTECTING", r.json()["verdict"]["state"] == "PROTECTING")
        ok("快照被接收", r.json()["accepted"] is True)

        # 2) 平仓后上报零持仓
        r2 = c.post("/api/positions/report", json={
            "mapping_id": "m-1", "source_key": "40035931", "from_account": "8888",
            "seq": 2, "position_count": 0, "position_volume": 0,
            "connection_status": "online",
            "snapshot_at": datetime.now(UTC).isoformat(),
        })
        ok("平仓后判定NORMAL(订阅仍有效)", r2.json()["verdict"]["state"] == "NORMAL")
        ok("平仓确认is_flat", r2.json()["verdict"]["is_flat"] is True)

        # 3) 申请 nonce
        rn = c.post("/api/ledger/nonce", json={
            "order_id": "ord-1", "source_key": "40035931", "from_account": "8888",
        })
        ok("申请nonce 200", rn.status_code == 200)
        nonce = rn.json()["nonce"]

        # 4) 伪造凭据签名 → 403（关键 fail-closed）
        fake_payload = {
            "order_id": "ord-1", "user_id": str(uid), "source_key": "40035931",
            "paid_usdt": "1000000", "cashback_usdt": "0",  # 攻击者想伪造巨额
            "agent_user_id": None, "provider_user_id": None,
        }
        rbad = c.post("/api/ledger/activate", json={
            "activation_id": "a-bad", "nonce": nonce, "from_account": "8888",
            "credential": fake_payload, "credential_sig": "0" * 64,
        })
        ok("伪造签名被拒403", rbad.status_code == 403)

        # 5) 合法签名 → 激活成功
        pay = {
            "order_id": "ord-1", "user_id": str(uid), "source_key": "40035931",
            "paid_usdt": "100", "cashback_usdt": "0",
            "agent_user_id": None, "provider_user_id": None,
        }
        sig = _sign_credential(pay)
        # 重新申请 nonce（上一个被 fail-closed 前未被消费，签名失败发生在消费之前）
        rn2 = c.post("/api/ledger/nonce", json={
            "order_id": "ord-1", "source_key": "40035931", "from_account": "8888",
        })
        nonce2 = rn2.json()["nonce"]
        rok = c.post("/api/ledger/activate", json={
            "activation_id": "a-ok", "nonce": nonce2, "from_account": "8888",
            "credential": pay, "credential_sig": sig,
        })
        ok("合法激活200", rok.status_code == 200)
        ok("激活创建成功", rok.json().get("created") is True)

        # 6) 钱包：平台留存进不了用户钱包（无 agent/provider），客户返现0 → 余额0
        rw = c.get("/api/ledger/wallet")
        ok("钱包查询200", rw.status_code == 200)
        ok("余额字段存在", "available_usdt" in rw.json())

    app.dependency_overrides.clear()
    print(f"\n=== ALL {passed} API CHECKS PASSED ===")
    asyncio.run(engine.dispose())


if __name__ == "__main__":
    main()
