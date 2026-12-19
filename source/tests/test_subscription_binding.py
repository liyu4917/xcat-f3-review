# -*- coding: utf-8 -*-
"""锁2：填从账号时的令牌绑定账号校验单元测试。

用假 _fetch 注入，不联网。覆盖：
- 未启用（无地址/无令牌）→ 放行
- 普通令牌（空绑定）→ 放行
- 锁账号令牌：命中放行、账号不符拒绝、server 不参与校验（填任意/留空都放行）
- 查询失败无缓存 → fail-open 放行；有缓存 → 沿用
"""
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from cross.subscription_binding import AccountBindingGate

passed = 0


def ok(label, cond):
    global passed
    if cond:
        passed += 1
        print("  PASS", label)
    else:
        print("  FAIL", label)
        raise AssertionError(label)


def gate_with(items):
    g = AccountBindingGate(member_api_url="https://xcatfx.com", sub_token="XCK:test")
    g._fetch = lambda: items
    return g


def main():
    print("=== 1) 未启用 → 放行 ===")
    g = AccountBindingGate(member_api_url="", sub_token="XCK:x")
    ok("未启用放行", g.verify("40021868", "WeTrade") == (True, "未启用令牌账号校验"))

    print("=== 2) 普通令牌（空绑定）→ 放行 ===")
    g = gate_with([])
    ok("空绑定放行", g.verify("40021868", "WeTrade")[0] is True)

    print("=== 3) 锁账号令牌：命中放行 ===")
    items = [{"login": "40021868", "server": "WeTrade-Demo"}]
    g = gate_with(items)
    ok("账号+server命中", g.verify("40021868", "WeTrade-Demo")[0] is True)

    print("=== 4) 账号不符 → 拒绝 ===")
    g = gate_with(items)
    ok("错账号拒绝", g.verify("99999999", "WeTrade-Demo")[0] is False)

    print("=== 5) server 不参与校验：填任意/留空都放行 ===")
    g = gate_with(items)
    ok("错server放行", g.verify("40021868", "OtherBroker")[0] is True)
    ok("留空server放行", g.verify("40021868", "")[0] is True)
    ok("None server放行", g.verify("40021868", None)[0] is True)

    print("=== 6) 非数字账号 → 拒绝 ===")
    g = gate_with(items)
    ok("非数字拒绝", g.verify("abc", "WeTrade-Demo")[0] is False)

    print("=== 7) server 留空宽松放行（老账号兼容）===")
    g = gate_with([{"login": "40021868", "server": ""}])
    ok("空绑定server放行", g.verify("40021868", "Anything")[0] is True)

    print("=== 8) 查询失败无缓存 → fail-open 放行 ===")
    g = AccountBindingGate(member_api_url="https://xcatfx.com", sub_token="XCK:x")
    def boom():
        raise RuntimeError("network down")
    g._fetch = boom
    ok("失败无缓存放行", g.verify("40021868", "WeTrade")[0] is True)

    print("=== 9) 查询失败有缓存 → 沿用缓存 ===")
    g = gate_with(items)
    g.bound_accounts()  # 先填缓存
    g._fetch = boom
    g.invalidate()  # 清时间 cache，但这样会清掉缓存... 改为直接强制过期
    g._cached_items = items
    g._cached_at = 0  # 过期
    ok("失败沿用缓存命中", g.verify("40021868", "WeTrade-Demo")[0] is True)
    ok("失败沿用缓存拒绝错号", g.verify("99999999", "WeTrade-Demo")[0] is False)

    print(f"\nALL_PASS={passed}")


if __name__ == "__main__":
    main()
