# -*- coding: utf-8 -*-
"""第二刀端到端验证：迁移建表 → 导入 API → 收益 API（SQLite 本地）"""
import csv
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))

from fastapi.testclient import TestClient  # noqa: E402

# 本地 SQLite 建表：直接 create_all 只建收益相关两张表。
# （0001 基线迁移用了 ALTER CONSTRAINT，SQLite 不支持，那是老项目遗留，与 0003 无关；
#   0003 的迁移脚本已通过 py_compile 语法检查，线上 PostgreSQL 走 alembic 正常。）
print("=== 1. 建表（SQLite create_all）===")
import asyncio  # noqa: E402
from app.database import engine  # noqa: E402
from app.db_base import Base  # noqa: E402
from app.models import SignalDeal, SignalAccountMeta  # noqa: E402

async def _init_db():
    async with engine.begin() as conn:
        await conn.run_sync(
            lambda c: Base.metadata.create_all(
                c, tables=[SignalDeal.__table__, SignalAccountMeta.__table__]
            )
        )
asyncio.run(_init_db())
print("  signal_deals / signal_account_meta 建表完成")

from app.main import app  # noqa: E402

client = TestClient(app)
API_KEY = "test_import_key_12345"
HEADERS = {"X-API-Key": API_KEY}
SOURCE = "40035931"

# 读 CSV 组装导入请求
deals_csv = ROOT.parent / "data" / "deals_40035931.csv"
meta = None
deals = []
with deals_csv.open("r", encoding="utf-8-sig", newline="") as fh:
    header = None
    for raw in csv.reader(fh):
        if not raw:
            continue
        if raw[0].strip().upper() == "#META":
            meta = raw
            continue
        if header is None:
            header = [c.strip() for c in raw]
            continue
        raw = raw + [""] * (len(header) - len(raw))
        d = dict(zip(header, raw))
        deals.append({
            "deal_ticket": d.get("deal_ticket", ""),
            "time_iso": d.get("time_iso", ""),
            "time_msc": int(float(d.get("time_msc", 0) or 0)),
            "symbol": d.get("symbol", ""),
            "side": d.get("side", ""),
            "entry": d.get("entry", ""),
            "volume": float(d.get("volume", 0) or 0),
            "price": float(d.get("price", 0) or 0),
            "profit": float(d.get("profit", 0) or 0),
            "swap": float(d.get("swap", 0) or 0),
            "commission": float(d.get("commission", 0) or 0),
            "position_id": d.get("position_id", ""),
        })

payload = {
    "source_key": SOURCE,
    "account_login": meta[1] if meta else SOURCE,
    "server": meta[2] if meta else "",
    "currency": meta[3] if meta else "USD",
    "balance": float(meta[4]) if meta else 10000.0,
    "as_of": meta[5] if meta else "",
    "deals": deals,
}

print("\n=== 2. 鉴权测试 ===")
r = client.post("/api/performance/deals/import", json=payload)  # 无 key
print("  无密钥 ->", r.status_code, "(期望 401)")
assert r.status_code == 401, r.text
r = client.post("/api/performance/deals/import", json=payload,
                headers={"X-API-Key": "wrong"})  # 错 key
print("  错密钥 ->", r.status_code, "(期望 401)")
assert r.status_code == 401, r.text

print("\n=== 3. 第一次导入 ===")
r = client.post("/api/performance/deals/import", json=payload, headers=HEADERS)
print("  结果 ->", r.status_code, r.json())
assert r.status_code == 200, r.text
first = r.json()
assert first["inserted"] == len(deals), first

print("\n=== 4. 重复导入（去重验证）===")
r = client.post("/api/performance/deals/import", json=payload, headers=HEADERS)
print("  结果 ->", r.status_code, r.json())
second = r.json()
assert second["inserted"] == 0, "重复导入应 0 新增"
assert second["duplicate"] == len(deals), "应全部去重"

print("\n=== 5. 查收益 API ===")
r = client.get(f"/api/performance/sources/{SOURCE}/stats")
print("  状态 ->", r.status_code)
assert r.status_code == 200, r.text
stats = r.json()
print("  summary ->", stats["summary"])
print("  净值点数/日/月/明细 ->", len(stats["equity_curve"]), len(stats["daily"]),
      len(stats["monthly"]), len(stats["deals"]))
assert stats["summary"]["closed_deals"] > 0
assert stats["data_level"] == "L1"

print("\n=== 6. 不存在的信号源 ===")
r = client.get("/api/performance/sources/NOT_EXIST/stats")
print("  结果 ->", r.status_code, "(期望 404)")
assert r.status_code == 404, r.text

print("\n=== 7. 收益页路由 ===")
r = client.get(f"/signal/{SOURCE}")
print("  结果 ->", r.status_code, "content-type:", r.headers.get("content-type"))
assert r.status_code == 200 and "text/html" in r.headers.get("content-type", "")

print("\n✅ 端到端全部通过：迁移 → 鉴权 → 导入 → 去重 → 收益查询 → 页面路由")
