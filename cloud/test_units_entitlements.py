# -*- coding: utf-8 -*-
"""第三刀单元测试：门禁纯函数（到期/宽限期/无权益/撤销）"""
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))

from app.services.entitlements import is_effectively_active  # noqa: E402

now = datetime.now(timezone.utc)

class FakeEnt:
    def __init__(self, status, expires_at, max_followers=2):
        self.status = status
        self.expires_at = expires_at
        self.max_followers = max_followers

print("=== 门禁纯函数测试 ===")

# 无权益
d = is_effectively_active(None, now)
print("  无权益 ->", d.as_dict())
assert not d.allowed and d.reason == "no_entitlement"

# 有效期内
d = is_effectively_active(FakeEnt("active", now + timedelta(days=10)), now)
print("  有效期内 ->", d.as_dict())
assert d.allowed and d.reason == "ok" and d.days_remaining == 10

# 已到期，无未平仓
d = is_effectively_active(FakeEnt("active", now - timedelta(days=1)), now)
print("  到期无持仓 ->", d.as_dict())
assert not d.allowed and d.reason == "expired" and not d.grace

# 已到期，有未平仓 → 宽限期放行
d = is_effectively_active(FakeEnt("active", now - timedelta(days=1)), now, has_open_positions=True)
print("  到期有持仓 ->", d.as_dict())
assert d.allowed and d.grace and d.reason == "expired"

# 撤销，即便有持仓也不放行
d = is_effectively_active(FakeEnt("revoked", now + timedelta(days=10)), now, has_open_positions=True)
print("  撤销有持仓 ->", d.as_dict())
assert not d.allowed and d.reason == "revoked"

# naive datetime 兼容（SQLite 场景）
d = is_effectively_active(
    FakeEnt("active", (now + timedelta(days=5)).replace(tzinfo=None)), now
)
print("  naive时间 ->", d.as_dict())
assert d.allowed and d.days_remaining == 5

print("\n✅ 门禁纯函数测试全部通过")
