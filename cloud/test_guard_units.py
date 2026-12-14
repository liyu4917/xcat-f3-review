# -*- coding: utf-8 -*-
"""整改 P1 单元测试：平仓保护状态机 + 持仓快照防旧覆盖 + nonce 一次性。"""
import asyncio
import sys
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))

from sqlalchemy import Column, String, Uuid as SAUuid
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.db_base import Base
from app.guard_models import GUARD_TABLES, AccountPositionSnapshot
from app.services.positions import judge_snapshot, record_snapshot
from app.services.nonce import issue_nonce, consume_nonce

D = datetime
UTC = timezone.utc


def uid():
    return uuid.uuid4()


async def main():
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.run_sync(lambda c: Base.metadata.create_all(c, tables=GUARD_TABLES))
    Session = async_sessionmaker(engine, expire_on_commit=False)
    passed = 0

    def ok(name, cond):
        nonlocal passed
        assert cond, "FAIL: " + name
        passed += 1
        print("  PASS", name)

    print("=== P1 平仓保护状态机测试 ===")
    now = D.now(UTC)

    def snap(count, vol, status="online", age_s=10, seq=1):
        return AccountPositionSnapshot(
            position_count=count, position_volume=vol,
            connection_status=status, snapshot_at=now - timedelta(seconds=age_s), seq=seq,
        )

    ok("无快照→待核验", judge_snapshot(None, now=now).state == "PENDING_CHECK")
    ok("有持仓(count>0)→保护中", judge_snapshot(snap(1, 0), now=now).state == "PROTECTING")
    ok("有持仓(vol>0)→保护中", judge_snapshot(snap(0, 0.01), now=now).state == "PROTECTING")
    ok("部分平仓剩2手→保护中", judge_snapshot(snap(2, 2.0), now=now).state == "PROTECTING")
    ok("快照过期→待核验", judge_snapshot(snap(0, 0, age_s=200), now=now).state == "PENDING_CHECK")
    ok("断线→待核验", judge_snapshot(snap(0, 0, status="offline"), now=now).state == "PENDING_CHECK")
    ok("unknown→待核验", judge_snapshot(snap(0, 0, status="unknown"), now=now).state == "PENDING_CHECK")
    v = judge_snapshot(snap(0, 0), now=now, subscription_active=False)
    ok("新鲜在线零持仓+已下架→结束", v.state == "ENDED" and v.is_flat)
    ok("新鲜零持仓不误判有仓", judge_snapshot(snap(0, 0), now=now).is_flat)

    # --- 快照防旧覆盖 ---
    print("=== P1 持仓快照防旧覆盖 ===")
    u, mid = uid(), "mapping-1"
    async with Session() as db:
        s1, c1 = await record_snapshot(
            db, user_id=u, mapping_id=mid, source_key="40035931",
            from_account="8888", broker_server="Exness", seq=5,
            position_count=3, position_volume=3.0, connection_status="online",
            snapshot_at=now,
        )
        await db.commit()
        ok("首次快照写入", c1 is True)
    async with Session() as db:
        s_old, c2 = await record_snapshot(
            db, user_id=u, mapping_id=mid, source_key="40035931",
            from_account="8888", broker_server="Exness", seq=3,  # 旧序号
            position_count=0, position_volume=0, connection_status="online",
            snapshot_at=now,
        )
        await db.commit()
        ok("旧序号被拒绝(不覆盖)", c2 is False and s_old.seq == 5)
    async with Session() as db:
        s_new, c3 = await record_snapshot(
            db, user_id=u, mapping_id=mid, source_key="40035931",
            from_account="8888", broker_server="Exness", seq=6,
            position_count=0, position_volume=0, connection_status="online",
            snapshot_at=now,
        )
        await db.commit()
        ok("新序号写入", c3 is True and s_new.seq == 6)
    async with Session() as db:
        s_dup, c4 = await record_snapshot(
            db, user_id=u, mapping_id=mid, source_key="40035931",
            from_account="8888", broker_server="Exness", seq=6,
            position_count=9, position_volume=9, connection_status="online",
            snapshot_at=now,
        )
        await db.commit()
        ok("重复序号幂等(不新增)", c4 is False)

    # --- nonce 一次性 ---
    print("=== P1 nonce 一次性挑战 ===")
    nu, order = uid(), "order-x"
    async with Session() as db:
        n = await issue_nonce(db, user_id=nu, order_id=order,
                              source_key="40035931", from_account="8888")
        await db.commit()
        nonce_val = n.nonce
    async with Session() as db:
        good = await consume_nonce(db, nonce=nonce_val, user_id=nu, order_id=order,
                                   source_key="40035931", from_account="8888")
        await db.commit()
        ok("nonce首次消费成功", good is True)
    async with Session() as db:
        again = await consume_nonce(db, nonce=nonce_val, user_id=nu, order_id=order,
                                    source_key="40035931", from_account="8888")
        await db.rollback()
        ok("nonce重放被拒", again is False)
    async with Session() as db:
        n2 = await issue_nonce(db, user_id=nu, order_id=order,
                               source_key="40035931", from_account="8888")
        await db.commit()
    async with Session() as db:
        wrong = await consume_nonce(db, nonce=n2.nonce, user_id=nu, order_id=order,
                                    source_key="40035931", from_account="9999")
        await db.rollback()
        ok("账号不匹配被拒", wrong is False)

    print(f"\n=== ALL {passed} CHECKS PASSED ===")
    await engine.dispose()


if __name__ == "__main__":
    asyncio.run(main())
