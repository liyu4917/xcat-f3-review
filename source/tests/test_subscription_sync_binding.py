# -*- coding: utf-8 -*-
"""relay 清单解析回归：带 bound_accounts 的新清单 + 旧 4 字段清单都兼容。"""
import asyncio
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from cross.subscription_sync import SubscriptionGate, hash_token

passed = 0


def ok(label, cond):
    global passed
    if cond:
        passed += 1
        print("  PASS", label)
    else:
        print("  FAIL", label)
        raise AssertionError(label)


async def main():
    tok = "XCK:abc123"
    h = hash_token(tok)

    print("=== 1) 新清单带 bound_accounts ===")
    g = SubscriptionGate(api_url="http://x/api", api_key="k", source_key="40035931", clock=lambda: 1000)
    items = [{
        "token_hash": h, "source_key": "40035931", "max_accounts": 2,
        "expires_at": 9999,
        "bound_accounts": [{"login": "40021868", "server": "TMGM-Demo"}],
    }]
    g._fetch_sync = lambda: items
    ok("同步成功", await g.sync_once() is True)
    entry = g._allow[h]
    ok("bound_accounts 已缓存", entry.bound_accounts == [{"login": "40021868", "server": "TMGM-Demo"}])
    ok("门禁放行", g.authorize(tok, lambda th: 0).token_hash == h)

    print("=== 2) 旧 4 字段清单兼容（无 bound_accounts）===")
    g2 = SubscriptionGate(api_url="http://x/api", api_key="k", source_key="40035931", clock=lambda: 1000)
    g2._fetch_sync = lambda: [{
        "token_hash": h, "source_key": "40035931", "max_accounts": 1, "expires_at": 9999,
    }]
    ok("旧清单同步成功", await g2.sync_once() is True)
    ok("bound_accounts 默认空", g2._allow[h].bound_accounts == [])

    print("=== 3) max_accounts=0 不放行（回归旧 bug）===")
    g3 = SubscriptionGate(api_url="http://x/api", api_key="k", source_key="40035931", clock=lambda: 1000)
    g3._fetch_sync = lambda: [{
        "token_hash": h, "source_key": "40035931", "max_accounts": 0, "expires_at": 9999,
    }]
    await g3.sync_once()
    ok("0 账号不进清单", h not in g3._allow)

    print(f"\nALL_PASS={passed}")


if __name__ == "__main__":
    asyncio.run(main())
