# -*- coding: utf-8 -*-
"""第四刀单元测试：凭据签发/验签、订单算价、权益同步、fail-closed、worker 守卫。

用 SQLite 内存库验证纯逻辑，不触碰链上、不写生产数据。
私钥/xpub 绝不出现；这里不涉及任何签名私钥。
"""
import asyncio
import json
import os
import sys
import uuid
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))
os.environ.setdefault("DATABASE_URL", "sqlite+aiosqlite:///:memory:")
os.environ.setdefault("SECRET_KEY", "test-signing-key-for-payment-credential")

from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.db_base import Base
from app.models import User, Order, SignalEntitlement, Subscription, Plan
from app.services import payment_credential as pc
from app.services.payment_orders import quote_amount, OrderQuoteError
from app.services.entitlement_sync import sync_paid_order_entitlement
from app.services.payment_worker import _config_ready


def uid():
    return uuid.uuid4()


async def main():
    passed = 0

    def ok(name, cond):
        nonlocal passed
        assert cond, "FAIL: " + name
        passed += 1
        print("  PASS", name)

    # ---------- 凭据签发/验签 ----------
    print("=== 第四刀：凭据签发/验签 ===")
    uid_u, oid, agent, provider = uid(), uid(), uid(), uid()
    inp = pc.CredentialBuildInput(
        order_id=oid, user_id=uid_u, source_key="40035931",
        paid_usdt=Decimal("100.50"), cashback_usdt=Decimal("10"),
        agent_user_id=agent, provider_user_id=provider, ttl_seconds=3600,
    )
    payload, sig = pc.issue_credential(inp)
    ok("签发产生64位签名", len(sig) == 64)
    ok("验签通过", pc.verify_credential(payload, sig))
    ok("篡改金额验签失败", not pc.verify_credential({**payload, "paid_usdt": "0.01"}, sig))
    ok("篡改受益人验签失败", not pc.verify_credential({**payload, "agent_user_id": str(uid())}, sig))
    ok("缺签名为False", not pc.verify_credential(payload, None))
    ok("短签名为False", not pc.verify_credential(payload, "abc"))
    ok("签名大写兼容", pc.verify_credential(payload, sig.upper()))
    parsed = pc.parse_credential(payload)
    ok("解析金额为Decimal", isinstance(parsed["paid_usdt"], Decimal) and parsed["paid_usdt"] == Decimal("100.50"))
    ok("解析cashback正确", parsed["cashback_usdt"] == Decimal("10"))
    ok("解析受益人正确", parsed["agent_user_id"] == str(agent) and parsed["provider_user_id"] == str(provider))

    past = pc.build_credential(inp, now=datetime.now(timezone.utc) - timedelta(hours=2))
    try:
        pc.parse_credential(past)
        ok("过期凭据被拒", False)
    except ValueError:
        ok("过期凭据被拒", True)

    no_ttl = pc.CredentialBuildInput(
        order_id=oid, user_id=uid_u, source_key="40035931",
        paid_usdt=Decimal("50"), ttl_seconds=0,
    )
    p2, s2 = pc.issue_credential(no_ttl)
    ok("无TTL凭据向后兼容", pc.verify_credential(p2, s2) and "expires_at" not in p2)
    try:
        pc.build_credential(pc.CredentialBuildInput(
            order_id=oid, user_id=uid_u, source_key="",
            paid_usdt=Decimal("1"), ttl_seconds=0))
        ok("空信号源拒绝签发", False)
    except ValueError:
        ok("空信号源拒绝签发", True)

    # ---------- 订单算价 ----------
    print("=== 第四刀：订单算价（服务端定价）===")
    ok("单账号1月=50", quote_amount(plan_code="m1_1", accounts=1, months=1) == Decimal("50.00"))
    ok("2账号1月=100", quote_amount(plan_code="m1_1", accounts=2, months=1) == Decimal("100.00"))
    ok("1账号3月=150", quote_amount(plan_code="m1_1", accounts=1, months=3) == Decimal("150.00"))
    ok("免费档=0", quote_amount(plan_code="free", accounts=1, months=1) == Decimal("0.00"))
    for args, label in [
        ({"plan_code": "bad", "accounts": 1, "months": 1}, "非法套餐码"),
        ({"plan_code": "m1_1", "accounts": 0, "months": 1}, "账号数0"),
        ({"plan_code": "m1_1", "accounts": 1, "months": 0}, "月数0"),
    ]:
        try:
            quote_amount(**args)
            ok(label + "拒绝", False)
        except OrderQuoteError:
            ok(label + "拒绝", True)

    # ---------- worker 配置守卫 ----------
    print("=== 第四刀：worker 配置守卫（fail-closed）===")
    ready, reason = _config_ready()
    ok("本地SQLite不启动worker", (not ready) and reason == "not_postgres")

    # ---------- 权益同步（SQLite 内存库）----------
    # Order 表有 3 个指向外部系统的 FK（provider_agreements/providers/signal_sources，
    # 本项目不定义）。给 metadata 注册同名空壳表，create_all 即可解析依赖，
    # 之后所有表用 ORM 正常建、正常 add —— UUID/DateTime/Numeric 全部由 SQLAlchemy 处理。
    print("=== 第四刀：支付成功→门禁权益同步 ===")
    from sqlalchemy import Table, Column as SaCol, Uuid as SAUuid, BigInteger
    for name, cols in [
        ("providers", [SaCol("provider_id", SAUuid, primary_key=True)]),
        ("signal_sources", [SaCol("source_id", SAUuid, primary_key=True)]),
        ("provider_agreements", [
            SaCol("id", BigInteger, primary_key=True),
            SaCol("provider_id", SAUuid, primary_key=True),
            SaCol("version", BigInteger, primary_key=True),
        ]),
    ]:
        if name not in Base.metadata.tables:
            Table(name, Base.metadata, *cols, extend_existing=True)

    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    tables = [User.__table__, Order.__table__, Plan.__table__,
              Subscription.__table__, SignalEntitlement.__table__]
    tables += [Base.metadata.tables[n] for n in ("providers", "signal_sources", "provider_agreements")]
    async with engine.begin() as conn:
        await conn.run_sync(lambda c: Base.metadata.create_all(c, tables=tables))
    Session = async_sessionmaker(engine, expire_on_commit=False)

    user_id, order_id = uid(), uid()
    now = datetime.now(timezone.utc)
    exp = now + timedelta(days=30)
    note = json.dumps({"source_key": "40035931", "accounts": 1, "months": 1})
    async with Session() as db:
        db.add(User(id=user_id, email="pay@test.com", password_hash="x", status="active"))
        await db.flush()
        plan = Plan(id=1, code="m1_1:a1m1", name="t", price_usdt=Decimal("50"),
                    quota_accounts=1, quota_sources=1, quota_devices=1,
                    duration_days=30, is_listed=True)
        db.add(plan)
        await db.flush()
        db.add(Order(
            id=order_id, user_id=user_id, order_type="plan", plan_id=1,
            price_usdt=Decimal("50"), status="paid", order_no="XPAY00000001",
            note=note, plan_snapshot={}, plan_snapshot_hash="0" * 64,
        ))
        db.add(Subscription(
            id=uid(), user_id=user_id, plan_id=1, source_order_id=order_id,
            status="active", starts_at=now, expires_at=exp,
        ))
        await db.commit()

        r1 = await sync_paid_order_entitlement(db, order_no="XPAY00000001")
        await db.commit()
        ok("paid订单同步成功", r1.action == "synced" and r1.source_key == "40035931")

        ent = await db.scalar(select(SignalEntitlement).where(SignalEntitlement.user_id == user_id))
        ok("门禁权益已创建且active", ent is not None and ent.status == "active")
        ok("权益来源标记为payment", ent.grant_source == "payment")
        ok("权益绑定source_order_id", ent.source_order_id == order_id)
        ok("max_followers来自账号数", ent.max_followers == 1)

        r2 = await sync_paid_order_entitlement(db, order_no="XPAY00000001")
        await db.commit()
        ok("重复同步幂等", r2.action == "already")
        cnt = (await db.scalars(select(SignalEntitlement).where(SignalEntitlement.user_id == user_id))).all()
        ok("权益无重复行", len(cnt) == 1)

        # 未支付订单不生成权益（换一个 plan 避免与 paid 订单撞 pending 唯一约束）
        plan2 = Plan(id=2, code="m1_2:a2m1", name="t2", price_usdt=Decimal("80"),
                     quota_accounts=2, quota_sources=1, quota_devices=2,
                     duration_days=30, is_listed=True)
        db.add(plan2)
        await db.flush()
        db.add(Order(
            id=uid(), user_id=user_id, order_type="plan", plan_id=2,
            price_usdt=Decimal("80"), status="pending", order_no="XPAY00000002",
            note=json.dumps({"source_key": "99999"}),
            plan_snapshot={}, plan_snapshot_hash="0" * 64,
        ))
        await db.commit()
        r3 = await sync_paid_order_entitlement(db, order_no="XPAY00000002")
        ok("未支付订单跳过", r3.action == "skipped_not_paid")

    await engine.dispose()

    print("\nALL_PAYMENT_UNITS_PASSED=%d" % passed)


if __name__ == "__main__":
    asyncio.run(main())
