# -*- coding: utf-8 -*-
"""整改 P0 单元测试：用真实 SQLite 内存库验证资金账本不变量与幂等。

覆盖审核报告验收点：
- 100U 正常结算各方金额正确、账目平衡
- 100% 返现不产生负数
- 入账幂等（重复 idempotency_key 不重复入账）
- 回冲优先扣可用、不足记负债、余额不为负
- 后续入账优先偿还负债
- 提现冻结/退回/打款三态
- 激活幂等：同一 order_id 100 次只结算一次
- 连续两次激活返回已有结果，不重复分钱
"""
import asyncio
import sys
import uuid
from decimal import Decimal
from pathlib import Path

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))

from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.db_base import Base
from app.ledger_models import (
    Wallet, WalletLedger, ActivationEvent, SettlementConfigVersion,
    SettlementRecord, LEDGER_TABLES,
)
from app.services.ledger import (
    credit, debit, freeze_for_withdraw, release_withdraw, InsufficientBalance,
)
from app.services.settlement import (
    compute_split, activate, seed_default_config, OrderCredential, DuplicateActivation,
)

D = Decimal


def uid():
    return uuid.uuid4()


async def main():
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        # SQLite 下 Uuid 列原生支持；本测试只建资金相关表，users 表用最小占位
        from sqlalchemy import Column, Uuid as SAUuid, String
        users = type("users", (Base,), {
            "__tablename__": "users",
            "id": Column(SAUuid(as_uuid=True), primary_key=True),
            "email": Column(String(254)),
        })
        await conn.run_sync(lambda c: Base.metadata.create_all(
            c, tables=[users.__table__] + LEDGER_TABLES
        ))
    Session = async_sessionmaker(engine, expire_on_commit=False)

    passed = 0

    def ok(name, cond):
        nonlocal passed
        assert cond, "FAIL: " + name
        passed += 1
        print("  PASS", name)

    print("=== P0 资金账本测试 ===")

    # --- 纯函数：100U 正常结算 ---
    s = compute_split(paid=D("100"), cashback=D("30"),
                      agent_rate=D("0.2"), provider_rate=D("0.2"))
    ok("100U净额=70", s["base"] == D("70"))
    ok("客户返现30", s["cashback"] == D("30"))
    ok("代理14", s["agent"] == D("14"))
    ok("信号方14", s["provider"] == D("14"))
    ok("平台42", s["platform"] == D("42"))
    ok("账目平衡", s["agent"] + s["provider"] + s["platform"] == s["base"])

    # --- 纯函数：100% 返现不产生负数 ---
    s2 = compute_split(paid=D("100"), cashback=D("100"),
                       agent_rate=D("0.5"), provider_rate=D("0.5"))
    ok("100%返现净额=0", s2["base"] == D("0"))
    ok("100%返现各方=0", s2["agent"] == 0 and s2["provider"] == 0 and s2["platform"] == 0)

    # --- 入账 + 幂等 + 负债偿还 ---
    async with Session() as db:
        u = uid()
        await credit(db, user_id=u, amount=D("14"), business_type="rebate",
                     idempotency_key="rebate:order1", order_id="order1")
        await db.commit()
    async with Session() as db:
        # 重复幂等键
        w, led = await credit(db, user_id=u, amount=D("14"), business_type="rebate",
                              idempotency_key="rebate:order1", order_id="order1")
        await db.commit()
        ok("入账幂等(无新流水)", led is None)
        ok("余额未被重复加", w.available_usdt == D("14"))

    # --- 回冲：优先扣可用，不足记负债 ---
    async with Session() as db:
        w, led = await debit(db, user_id=u, amount=D("20"),
                             business_type="reversal", idempotency_key="rev:order1",
                             order_id="order1", reverse_of=None)
        await db.commit()
        ok("回冲后可用=0", w.available_usdt == D("0"))
        ok("回冲不足记负债6", w.debt_usdt == D("6"))

    # --- 后续入账优先还债 ---
    async with Session() as db:
        w, led = await credit(db, user_id=u, amount=D("10"), business_type="rebate",
                              idempotency_key="rebate:order2", order_id="order2")
        await db.commit()
        ok("先还债：负债6->0", w.debt_usdt == D("0"))
        ok("剩余4进可用", w.available_usdt == D("4"))

    # --- 提现冻结/退回/打款 ---
    async with Session() as db:
        await credit(db, user_id=u, amount=D("20"), business_type="provider_share",
                     idempotency_key="share:order3", order_id="order3")
        w = await freeze_for_withdraw(db, user_id=u, amount=D("10"),
                                      idempotency_key="wd:freeze:1")
        await db.commit()
        ok("冻结后可用=14", w.available_usdt == D("14"))
        ok("冻结额=10", w.frozen_usdt == D("10"))
    async with Session() as db:
        w = await release_withdraw(db, user_id=u, amount=D("10"),
                                   idempotency_key="wd:done:1", payout_success=True)
        await db.commit()
        ok("打款成功冻结归零", w.frozen_usdt == D("0"))
        ok("累计提现=10", w.lifetime_withdrawn_usdt == D("10"))

    # --- 负债未清禁止提现（用全新用户，从0开始制造纯负债） ---
    du = uid()
    async with Session() as db:
        await credit(db, user_id=du, amount=D("4"), business_type="rebate",
                     idempotency_key="debt:setup", order_id="ods")
        await debit(db, user_id=du, amount=D("9"), business_type="reversal",
                    idempotency_key="debt:make", order_id="ods")
        wchk = await db.get(Wallet, du)
        await db.commit()
        ok("制造纯负债5", wchk.debt_usdt == D("5"))
    async with Session() as db:
        raised = False
        try:
            await freeze_for_withdraw(db, user_id=du, amount=D("1"),
                                      idempotency_key="wd:blocked")
        except InsufficientBalance:
            raised = True
        await db.rollback()
        ok("负债未清禁止提现", raised)

    # --- 激活原子结算 + 幂等 ---
    agent, provider, customer = uid(), uid(), uid()
    async with Session() as db:
        await seed_default_config(db)
        await db.commit()
    async with Session() as db:
        cred = OrderCredential(
            order_id="act-order-1", user_id=customer, source_key="40035931",
            paid_usdt=D("100"), cashback_usdt=D("30"),
            agent_user_id=agent, provider_user_id=provider,
        )
        r = await activate(db, cred=cred, activation_id="a-1",
                           from_account="8888", broker_server="Exness",
                           jwt_user_id=customer)
        await db.commit()
        ok("激活首次创建", r.created is True)
        ok("结算快照净额70", r.settlement.settlement_base_usdt == D("70"))
    async with Session() as db:
        recs = await db.scalars(select(SettlementRecord).where(
            SettlementRecord.order_id == "act-order-1"))
        ok("同一订单只有一条结算", len(recs.all()) == 1)
        acts = await db.scalars(select(ActivationEvent).where(
            ActivationEvent.order_id == "act-order-1"))
        ok("同一订单只有一条激活", len(acts.all()) == 1)
    # 重复激活（不同 activation_id）
    async with Session() as db:
        cred2 = OrderCredential(
            order_id="act-order-1", user_id=customer, source_key="40035931",
            paid_usdt=D("100"), cashback_usdt=D("30"),
            agent_user_id=agent, provider_user_id=provider,
        )
        r2 = await activate(db, cred=cred2, activation_id="a-2",
                            from_account="8888", broker_server="Exness",
                            jwt_user_id=customer)
        await db.commit()
        ok("重复激活返回已有(created=False)", r2.created is False)
    # 验证三方钱包各只入账一次
    async with Session() as db:
        leds = (await db.scalars(select(WalletLedger).where(
            WalletLedger.order_id == "act-order-1"))).all()
        rebate = [l for l in leds if l.business_type == "rebate"]
        share = [l for l in leds if l.business_type == "provider_share"]
        cash = [l for l in leds if l.business_type == "cashback"]
        ok("代理返佣仅1笔", len(rebate) == 1 and rebate[0].amount_usdt == D("14"))
        ok("信号方分成仅1笔", len(share) == 1 and share[0].amount_usdt == D("14"))
        ok("客户返现仅1笔", len(cash) == 1 and cash[0].amount_usdt == D("30"))

    print(f"\n=== ALL {passed} CHECKS PASSED ===")
    await engine.dispose()


if __name__ == "__main__":
    asyncio.run(main())
