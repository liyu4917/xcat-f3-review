# -*- coding: utf-8 -*-
"""第四刀全链路测试：测试 xpub 派生 → 订单地址绑定 → 到账扫描 → 交易确认。

测试数据：
- 测试助记词是公开测试向量（"test test ... junk"），只在测试内存派生 xpub，
  不入库、不进 Git、不代表任何真实资金。
- 正式 xpub / 签名私钥绝不出现在本文件；xpub 从不当签名密钥。
- RPC 用 FakeTransport 模拟标准 EVM JSON-RPC 返回，不依赖任何外部节点或注册。
"""
import asyncio
import json
import os
import sys
import uuid
from decimal import Decimal
from pathlib import Path

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))
os.environ.setdefault("DATABASE_URL", "sqlite+aiosqlite:///:memory:")
os.environ.setdefault("SECRET_KEY", "test-key")

from bip_utils import Bip39SeedGenerator, Bip44, Bip44Coins, Bip44Changes
from web3 import Web3

from sqlalchemy import CheckConstraint, text

from app.db_base import Base
from app.services.hd_address_derivation import BscHdAddressDeriver
from app.services.rpc_config import (
    FailoverRpcClient, RpcEndpoint, RpcError, TRANSFER_TOPIC,
    DEFAULT_BSC_USD_CONTRACT, DEFAULT_BSC_USD_DECIMALS,
)
from app.services.bsc_scanner import (
    _decode_transfer_log, TransferEvidence, ScannerError,
)


TEST_MNEMONIC = "test test test test test test test test test test test junk"
TEST_WALLET_KEY = "xcat_bsc_test_v1"


def uid():
    return uuid.uuid4()


def sqlite_without_pg_checks(tables):
    """SQLite 不支持 PG 的 `~` 正则 CHECK；仅建表时临时摘掉，建完恢复。"""
    removed = []
    for tbl in tables:
        for con in list(tbl.constraints):
            if isinstance(con, CheckConstraint) and "~" in str(con.sqltext):
                tbl.constraints.discard(con)
                removed.append((tbl, con))
    return removed


def restore_pg_checks(removed):
    for tbl, con in removed:
        tbl.constraints.add(con)


def make_test_xpub() -> str:
    seed = Bip39SeedGenerator(TEST_MNEMONIC).Generate()
    acc = Bip44.FromSeed(seed, Bip44Coins.ETHEREUM).Purpose().Coin().Account(0)
    return acc.PublicKey().ToExtended()


def topic_addr(addr: str) -> str:
    return "0x" + "0" * 24 + addr[2:].lower()


async def main():
    passed = 0

    def ok(name, cond):
        nonlocal passed
        assert cond, "FAIL: " + name
        passed += 1
        print("  PASS", name)

    # ---------- 1. 测试 xpub 派生 ----------
    print("=== 1. 测试 xpub 收款地址派生（路径 m/44'/60'/0'/0）===")
    xpub = make_test_xpub()
    ok("测试xpub为account级公钥", xpub.startswith("xpub"))
    deriver = BscHdAddressDeriver(wallet_key=TEST_WALLET_KEY, account_xpub=xpub)
    ok("派生路径正确", deriver.derivation_path == "m/44'/60'/0'/0")
    ok("wallet_key为测试ID", deriver.wallet_key == TEST_WALLET_KEY)

    addr0 = deriver.derive(0).address
    addr1 = deriver.derive(1).address
    ok("索引0地址为已知测试地址", addr0.lower() == "0xf39fd6e51aad88f6f4ce6ab8827279cfffb92266")
    ok("索引1地址为已知测试地址", addr1.lower() == "0x70997970c51812dc3a010c7d01b50e0d17dc79c8")
    ok("不同索引地址不同", addr0 != addr1)
    # xprv / 测试网 tpub 必须被拒（xpub 不当签名密钥）
    for bad in ("xprv9s21ZrQH143K", "tpubDD" + "x" * 100):
        try:
            BscHdAddressDeriver(wallet_key=TEST_WALLET_KEY, account_xpub=bad)
            ok("非xpub被拒", False)
        except Exception:
            ok("非xpub被拒", True)

    # ---------- 2. 订单地址绑定（payment_intents 用 fake preflight 落库）----------
    print("=== 2. 订单与收款地址绑定（SQLite）===")
    from sqlalchemy import text as st, select
    from sqlalchemy.ext.asyncio import create_async_engine, async_sessionmaker
    from app.models import User, Order, PaymentIntent, Plan

    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    # 注册外部 FK 空壳表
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

    pay_tables = [User.__table__, Order.__table__, Plan.__table__, PaymentIntent.__table__,
                  __import__("app.models", fromlist=["PaymentAddressCursor"]).PaymentAddressCursor.__table__]
    pay_tables += [Base.metadata.tables[n] for n in ("providers", "signal_sources", "provider_agreements")]
    removed_checks = sqlite_without_pg_checks(pay_tables)
    try:
        async with engine.begin() as conn:
            await conn.run_sync(lambda c: Base.metadata.create_all(c, tables=pay_tables))
    finally:
        restore_pg_checks(removed_checks)
    # 状态事件表是裸 SQL 写入，没有 ORM 模型，测试里补一张最小表
    async with engine.begin() as conn:
        await conn.execute(text(
            """
            CREATE TABLE payment_status_events (
                payment_intent_id VARCHAR(36) NOT NULL,
                old_status VARCHAR(24),
                new_status VARCHAR(24) NOT NULL,
                actor VARCHAR(32) NOT NULL,
                reason VARCHAR(64) NOT NULL,
                evidence JSON,
                created_at DATETIME DEFAULT CURRENT_TIMESTAMP NOT NULL
            )
            """
        ))
    Session = async_sessionmaker(engine, expire_on_commit=False)

    from app.services.payment_intents import PaymentPreflight, create_order_and_payment_intent

    preflight = PaymentPreflight(
        deriver=deriver, scan_from_block=100, ttl_seconds=1800, required_confirmations=3,
    )
    user_id = uid()
    async with Session() as db:
        db.add(User(id=user_id, email="flow@test.com", password_hash="x", status="active"))
        await db.flush()
        plan = Plan(id=1, code="m1_1", name="p", price_usdt=Decimal("50"),
                    quota_accounts=1, quota_sources=1, quota_devices=1,
                    duration_days=30, is_listed=True)
        db.add(plan)
        await db.flush()
        order, intent = await create_order_and_payment_intent(
            db, user_id=user_id, plan_id=1, preflight=preflight,
        )
        await db.commit()
        ok("订单创建成功", order.order_no.startswith("X"))
        ok("收款地址已派生并绑定", intent.receive_address == addr0)
        ok("期望金额=50 USDT(atomic)", int(intent.expected_amount_atomic) == 50 * 10 ** 18)
        ok("意图状态created", intent.status == "created")
        order_no, bound_addr = order.order_no, intent.receive_address

    # ---------- 3. 到账扫描：标准 JSON-RPC get_logs → Transfer evidence ----------
    print("=== 3. 到账扫描（Transfer log 解析）===")
    tx_hash = "0x" + "ab" * 32
    block_hash = "0x" + "cd" * 32
    from_addr = "0x1111111111111111111111111111111111111111"
    amount_atomic = 50 * 10 ** 18
    raw_log = {
        "address": DEFAULT_BSC_USD_CONTRACT,
        "topics": [TRANSFER_TOPIC, topic_addr(from_addr), topic_addr(bound_addr)],
        "data": "0x" + format(amount_atomic, "064x"),
        "blockNumber": 101, "logIndex": 0, "transactionHash": tx_hash,
        "blockHash": block_hash, "removed": False,
    }
    receipt = {
        "status": 1, "blockNumber": 101, "blockHash": block_hash,
        "transactionHash": tx_hash,
        "logs": [dict(raw_log)],
    }

    class FakeRpc:
        def get_receipt(self, h):
            return receipt

    evidence = _decode_transfer_log(
        dict(raw_log),
        intent_by_address={bound_addr.lower(): str(uuid.uuid4())},
        chain_id=56, token_contract=DEFAULT_BSC_USD_CONTRACT,
        rpc=FakeRpc(), receipt_cache={},
    )
    ok("Transfer log 解析为 evidence", evidence is not None)
    ok("金额正确(50 USDT)", int(evidence.amount_atomic) == amount_atomic)
    ok("收款地址匹配", evidence.to_address.lower() == bound_addr.lower())
    ok("区块号/哈希正确", evidence.block_number == 101 and evidence.block_hash == block_hash)

    # 错误 amount / 错误接收地址应丢弃
    bad_log = dict(raw_log)
    bad_log["topics"] = [TRANSFER_TOPIC, topic_addr(from_addr), topic_addr("0x" + "22" * 20)]
    ok("非本订单地址丢弃", _decode_transfer_log(
        bad_log, intent_by_address={bound_addr.lower(): "x"}, chain_id=56,
        token_contract=DEFAULT_BSC_USD_CONTRACT, rpc=FakeRpc(), receipt_cache={}) is None)

    # ---------- 4. RPC get_logs 规范化 + 故障切换 ----------
    print("=== 4. 标准 JSON-RPC get_logs + 主备切换 ===")
    call_log = []

    def fake_transport(method, params, endpoint):
        call_log.append((endpoint.name, method))
        if endpoint.name == "primary" and method == "eth_getLogs":
            raise RpcError("rate_limited", "429")  # 主节点限流 → 切备
        if method == "eth_getLogs":
            # 标准 JSON-RPC 返回 hex quantity
            return [dict(raw_log, blockNumber="0x65", logIndex="0x0")]
        if method == "eth_getTransactionReceipt":
            return dict(receipt, status="0x1", blockNumber="0x65")
        raise RpcError("rpc_error", "unexpected")

    rpc = FailoverRpcClient(
        endpoints=[RpcEndpoint("primary", "https://p/x"), RpcEndpoint("backup", "https://b/x")],
        chain_id=56, token_contract=DEFAULT_BSC_USD_CONTRACT,
        token_decimals=DEFAULT_BSC_USD_DECIMALS,
        max_retries=1, backoff_seconds=0, rate_limit_backoff_seconds=0,
        transport=fake_transport,
    )
    logs = rpc.get_logs(100, 102, [topic_addr(bound_addr)])
    ok("主节点限流后切备节点成功", len(logs) == 1)
    ok("get_logs 走了备节点", any(n == "backup" for n, _ in call_log))
    ok("blockNumber 规范化为 int", logs[0]["blockNumber"] == 101)
    ok("logIndex 规范化为 int", logs[0]["logIndex"] == 0)
    rec = rpc.get_receipt(tx_hash)
    ok("receipt status 规范化为 int", rec["status"] == 1)

    # ---------- 5. chain56 / USDT 合约 / 精度核对 ----------
    print("=== 5. 主网参数核对 ===")
    ok("Chain ID = 56", rpc.chain_id == 56)
    ok("USDT合约地址正确", DEFAULT_BSC_USD_CONTRACT.lower() == "0x55d398326f99059ff775485246999027b3197955")
    ok("USDT精度=18", DEFAULT_BSC_USD_DECIMALS == 18)
    ok("GenerateTestXpubNonce 无签名私钥字段", not hasattr(deriver, "_private") and not hasattr(deriver, "sign"))

    await engine.dispose()
    print("\nALL_PAYMENT_FLOW_PASSED=%d" % passed)


if __name__ == "__main__":
    asyncio.run(main())
