# -*- coding: utf-8 -*-
"""第四刀：分时段轮询 + 验明正身缓存单元测试（不联网）。"""
import os
import sys
from datetime import datetime, timezone, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))
os.environ.setdefault("DATABASE_URL", "sqlite+aiosqlite:///:memory:")
os.environ.setdefault("SECRET_KEY", "test-key")

from app.config import settings
from app.services.poll_schedule import current_interval
from app.services.rpc_config import (
    FailoverRpcClient, RpcEndpoint, RpcError,
    DEFAULT_BSC_USD_CONTRACT,
)


def beijing(hour: int, minute: int = 0) -> datetime:
    return datetime(2026, 12, 11, hour, minute, tzinfo=timezone(timedelta(hours=8)))


def main():
    passed = 0

    def ok(name, cond):
        nonlocal passed
        assert cond, "FAIL: " + name
        passed += 1
        print("  PASS", name)

    print("=== 1. 分时段边界（北京 8:00–23:00 白天）===")
    for h in (8, 9, 12, 22):
        r = current_interval(now=beijing(h))
        ok("北京 %02d 点为白天6秒" % h, r["phase"] == "day" and r["interval_seconds"] == 6.0)
    for h in (0, 3, 7, 23):
        r = current_interval(now=beijing(h))
        ok("北京 %02d 点为夜间18秒" % h, r["phase"] == "night" and r["interval_seconds"] == 18.0)
    ok("边界 22:59 仍白天", current_interval(now=beijing(22, 59))["phase"] == "day")
    ok("边界 23:00 转夜间", current_interval(now=beijing(23, 0))["phase"] == "night")
    ok("边界 08:00 转白天", current_interval(now=beijing(8, 0))["phase"] == "day")
    ok("返回带时区与本地时间", current_interval(now=beijing(12))["local_time"].startswith("2026-12-11"))

    print("=== 2. 配置可改（不改代码）===")
    old = (settings.BSC_POLL_DAY_START_HOUR, settings.BSC_POLL_DAY_END_HOUR,
           settings.BSC_POLL_DAY_INTERVAL_SECONDS, settings.BSC_POLL_NIGHT_INTERVAL_SECONDS)
    try:
        settings.BSC_POLL_DAY_START_HOUR = 9
        settings.BSC_POLL_DAY_END_HOUR = 18
        settings.BSC_POLL_DAY_INTERVAL_SECONDS = 5
        settings.BSC_POLL_NIGHT_INTERVAL_SECONDS = 10
        ok("改窗口后 8 点变夜间", current_interval(now=beijing(8))["interval_seconds"] == 10.0)
        ok("改窗口后 12 点白天5秒", current_interval(now=beijing(12))["interval_seconds"] == 5.0)
        ok("改窗口后 19 点变夜间", current_interval(now=beijing(19))["interval_seconds"] == 10.0)
    finally:
        (settings.BSC_POLL_DAY_START_HOUR, settings.BSC_POLL_DAY_END_HOUR,
         settings.BSC_POLL_DAY_INTERVAL_SECONDS, settings.BSC_POLL_NIGHT_INTERVAL_SECONDS) = old

    print("=== 3. 验明正身缓存 ===")
    calls = []

    def transport(method, params, endpoint):
        calls.append((endpoint.name, method))
        if method == "eth_chainId":
            return "0x38"
        if method == "eth_getCode":
            return "0x60806040"
        if method == "eth_call":
            return "0x" + format(18, "064x")
        raise RpcError("unexpected_method", method)

    endpoints = [RpcEndpoint("primary", "https://p.invalid/x"), RpcEndpoint("backup", "https://b.invalid/x")]
    old_ttl = settings.BSC_RPC_VERIFY_CACHE_SECONDS
    try:
        settings.BSC_RPC_VERIFY_CACHE_SECONDS = 86400
        client = FailoverRpcClient(endpoints=endpoints, chain_id=56, transport=transport,
                                   max_retries=1, backoff_seconds=0, rate_limit_backoff_seconds=0)
        client.verify_asset()
        ok("首次校验发3次请求", len(calls) == 3)
        ok("缓存命中状态valid", client.health()["verify_cache"]["state"] == "valid")
        calls.clear()
        client.verify_asset()
        ok("二次校验0请求(缓存命中)", len(calls) == 0)

        # 主备切换 → 缓存失效重验
        def failing_primary(method, params, endpoint):
            if endpoint.name == "primary" and method == "eth_chainId":
                raise RpcError("transport_error", "primary down")
            return transport(method, params, endpoint)

        client2 = FailoverRpcClient(endpoints=endpoints, chain_id=56, transport=failing_primary,
                                    max_retries=1, backoff_seconds=0, rate_limit_backoff_seconds=0)
        client2.verify_asset()
        ok("主节点故障切备后校验成功", client2.health()["verify_cache"]["state"] == "valid")
        # 故障切换会清缓存；校验完成后重新建立缓存（此时 active 指向最后成功的节点）
        ok("切换后缓存重建且绑定当前节点集合", client2.health()["verify_cache"]["state"] == "valid"
           and client2._verify_cache is not None)

        # 校验失败不清缓存不放行
        def bad_chain(method, params, endpoint):
            if method == "eth_chainId":
                return "0x1"  # 错链
            return transport(method, params, endpoint)

        client3 = FailoverRpcClient(endpoints=[endpoints[0]], chain_id=56, transport=bad_chain,
                                    max_retries=1, backoff_seconds=0, rate_limit_backoff_seconds=0)
        try:
            client3.verify_asset()
            ok("错链被拒", False)
        except RpcError:
            ok("错链被拒", True)
        ok("失败后缓存清空", client3.health()["verify_cache"]["state"] == "failed")

        # TTL=0 关闭缓存
        settings.BSC_RPC_VERIFY_CACHE_SECONDS = 0
        calls.clear()
        client4 = FailoverRpcClient(endpoints=[endpoints[0]], chain_id=56, transport=transport,
                                    max_retries=1, backoff_seconds=0, rate_limit_backoff_seconds=0)
        client4.verify_asset()
        client4.verify_asset()
        ok("TTL=0 每轮都验(6次请求)", len(calls) == 6)
        ok("关闭缓存状态正确", client4.health()["verify_cache"]["state"] == "disabled")
    finally:
        settings.BSC_RPC_VERIFY_CACHE_SECONDS = old_ttl

    print("\nALL_POLL_SCHEDULE_PASSED=%d" % passed)


if __name__ == "__main__":
    main()
