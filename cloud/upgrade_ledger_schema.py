# -*- coding: utf-8 -*-
"""增量建表：整改 P0 资金账本 5 张表。幂等，可重复执行，不动已有任何表和数据。

用法（线上新机）：
    cd /opt/xcat-new && venv/bin/python upgrade_ledger_schema.py

本地验证（SQLite）：见 tests/test_ledger_units.py 用内存库 create_all。
"""
import asyncio

from app.db_base import Base
from app.database import engine
# 关键：must import models so that the pre-existing `users` table definition
# is registered into Base.metadata. New tables have FK -> users.id; without
# this import SQLAlchemy's dependency sort raises NoReferencedTableError.
# create_all(tables=to_create) still only creates the missing new tables.
import app.models  # noqa: F401  (registers users/admin_* etc. into metadata)
from app.ledger_models import LEDGER_TABLES
from app.guard_models import GUARD_TABLES

ALL_NEW_TABLES = LEDGER_TABLES + GUARD_TABLES


async def main():
    existing = set()
    # 用独立连接先读现有表，避免 create_all 触碰它们
    async with engine.begin() as conn:
        def _inspect(c):
            return set(c.dialect.get_table_names(c))
        existing = await conn.run_sync(_inspect)
    to_create = [t for t in ALL_NEW_TABLES if t.name not in existing]
    print("EXISTING_TABLES=", sorted(existing))
    print("TO_CREATE=", [t.name for t in to_create])
    if to_create:
        async with engine.begin() as conn:
            await conn.run_sync(lambda c: Base.metadata.create_all(c, tables=to_create))
    print("LEDGER_SCHEMA_OK created=", [t.name for t in to_create])
    await engine.dispose()


if __name__ == "__main__":
    asyncio.run(main())
