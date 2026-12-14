# -*- coding: utf-8 -*-
"""第四刀：RPC 服务商对比测试 + 主备故障切换验证。

默认离线自检：不联网、不需要任何 API Key，验证故障切换 / 限流退避 /
fail-closed / Key 脱敏 / 同一套 USDT Transfer 扫描程序的一致性。

--live 模式：从候选配置文件（默认 rpc_providers.example.json）逐个读取节点，
对每个节点跑同一套标准 EVM JSON-RPC 探测，统计延迟、请求量、限流、
eth_getLogs 小/大范围支持度、receipt 一致性，输出对比表。
任何 API Key 都不写进脚本，也不打印完整 URL。
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))
os.environ.setdefault("DATABASE_URL", "sqlite+aiosqlite:///:memory:")
os.environ.setdefault("SECRET_KEY", "test-key")

from app.services.rpc_config import (
    DEFAULT_BSC_USD_CONTRACT,
    DEFAULT_BSC_USD_DECIMALS,
    TRANSFER_TOPIC,
    FailoverRpcClient,
    RpcEndpoint,
    RpcError,
)
from app.services.bsc_scanner import _decode_transfer_log

CHAIN_ID = 56
DECIMALS_SELECTOR = "0x313ce567"  # ERC20 decimals()
SMALL_BLOCKS = 2
WIDE_BLOCKS = 200
TX_HASH = "0x" + "ab" * 32
BLOCK_HASH = "0x" + "cd" * 32
FROM_ADDR = "0x" + "11" * 20
TO_ADDR = "0xf39Fd6e51aad88F6F4ce6aB8827279cffFb92266"
AMOUNT_ATOMIC = 50 * 10 ** 18


def _topic(addr: str) -> str:
    return "0x" + "0" * 24 + addr[2:].lower()


def _as_int(value: Any) -> int:
    if isinstance(value, bool):
        raise ValueError("bool is not a quantity")
    if isinstance(value, int):
        return value
    if isinstance(value, str) and value.startswith("0x"):
        return int(value, 16)
    return int(value)


def _sample_log() -> dict[str, Any]:
    return {
        "address": DEFAULT_BSC_USD_CONTRACT,
        "topics": [TRANSFER_TOPIC, _topic(FROM_ADDR), _topic(TO_ADDR)],
        "data": "0x" + format(AMOUNT_ATOMIC, "064x"),
        "blockNumber": "0x65",
        "logIndex": "0x0",
        "transactionHash": TX_HASH,
        "blockHash": BLOCK_HASH,
        "removed": False,
    }


def _sample_receipt() -> dict[str, Any]:
    return {
        "status": "0x1",
        "blockNumber": "0x65",
        "blockHash": BLOCK_HASH,
        "transactionHash": TX_HASH,
        "logs": [dict(_sample_log())],
    }


def _transport(primary_errors: dict[str, str] | None, calls: list[tuple[str, str]]):
    """Fake transport：模拟主节点失败，备节点返回标准 JSON-RPC。"""
    primary_errors = primary_errors or {}

    def call(method: str, params: list[Any], endpoint: RpcEndpoint) -> Any:
        calls.append((endpoint.name, method))
        if endpoint.name == "primary" and method in primary_errors:
            raise RpcError(primary_errors[method], "simulated primary failure")
        if method == "eth_chainId":
            return "0x38"
        if method == "eth_getCode":
            return "0x60806040"
        if method == "eth_call":
            return "0x" + format(DEFAULT_BSC_USD_DECIMALS, "064x")
        if method == "eth_getLogs":
            return [dict(_sample_log())]
        if method == "eth_getTransactionReceipt":
            return _sample_receipt()
        raise RpcError("unexpected_method", method)

    return call


def offline_selfcheck() -> int:
    print("=== 离线自检：故障切换 / 限流 / fail-closed / 脱敏 / 扫描一致性 ===")
    passed = 0

    def ok(name: str, cond: bool) -> None:
        nonlocal passed
        assert cond, "FAIL: " + name
        passed += 1
        print("  PASS", name)

    endpoints = [RpcEndpoint("primary", "https://primary.invalid/x"),
                 RpcEndpoint("backup", "https://backup.invalid/x")]

    # 1. 429 限流 → 切备节点
    calls: list[tuple[str, str]] = []
    client = FailoverRpcClient(
        endpoints=endpoints, chain_id=CHAIN_ID,
        transport=_transport({"eth_getLogs": "rate_limited"}, calls),
        max_retries=1, backoff_seconds=0, rate_limit_backoff_seconds=0,
    )
    logs = client.get_logs(100, 102, [_topic(TO_ADDR)])
    ok("主节点限流后备节点接管", len(logs) == 1 and any(n == "backup" for n, _ in calls))
    ok("JSON-RPC quantity 已规范化", logs[0]["blockNumber"] == 101 and logs[0]["logIndex"] == 0)

    # 2. 传输错误 → 按 max_retries 重试后切备
    calls.clear()
    client = FailoverRpcClient(
        endpoints=endpoints, chain_id=CHAIN_ID,
        transport=_transport({"eth_getLogs": "transport_error"}, calls),
        max_retries=2, backoff_seconds=0, rate_limit_backoff_seconds=0,
    )
    logs = client.get_logs(100, 102, [_topic(TO_ADDR)])
    primary_attempts = sum(1 for n, m in calls if n == "primary" and m == "eth_getLogs")
    ok("传输错误重试次数受配置约束", primary_attempts == 2)
    ok("重试耗尽后切备节点", len(logs) == 1 and any(n == "backup" for n, _ in calls))

    # 3. 全节点失败 → fail-closed，绝不返回假数据
    def all_fail(method: str, params: list[Any], endpoint: RpcEndpoint) -> Any:
        raise RpcError("transport_error", "all nodes down")

    client = FailoverRpcClient(
        endpoints=endpoints, chain_id=CHAIN_ID, transport=all_fail,
        max_retries=1, backoff_seconds=0, rate_limit_backoff_seconds=0,
    )
    try:
        client.get_logs(100, 102, [_topic(TO_ADDR)])
        ok("全节点失败时 fail-closed", False)
    except RpcError:
        ok("全节点失败时 fail-closed", True)

    # 4. 日志脱敏：不输出 URL / Key
    secret_ep = RpcEndpoint("secret", "https://secret.host/{API_KEY}", api_key="TOPSECRET_KEY")
    ok("端点日志不含 API Key", "TOPSECRET_KEY" not in secret_ep.redacted())
    ok("端点日志不含完整 URL", "secret.host/{API_KEY}" not in secret_ep.redacted())

    # 5. 主备切换拿到的数据，用同一套 Transfer 扫描程序解析结果一致
    calls.clear()
    client = FailoverRpcClient(
        endpoints=endpoints, chain_id=CHAIN_ID,
        transport=_transport({"eth_getLogs": "server_error"}, calls),
        max_retries=1, backoff_seconds=0, rate_limit_backoff_seconds=0,
    )
    logs = client.get_logs(100, 102, [_topic(TO_ADDR)])
    evidence = _decode_transfer_log(
        dict(logs[0]),
        intent_by_address={TO_ADDR.lower(): "intent-1"},
        chain_id=CHAIN_ID,
        token_contract=DEFAULT_BSC_USD_CONTRACT,
        rpc=client,
        receipt_cache={},
    )
    ok("切换后日志可被同一扫描程序解析", evidence is not None)
    ok("切换后金额解析一致", evidence is not None and int(evidence.amount_atomic) == AMOUNT_ATOMIC)
    ok("切换后收款地址一致", evidence is not None and evidence.to_address.lower() == TO_ADDR.lower())

    print("OFFLINE_RPC_SELFCHECK_PASSED=%d" % passed)
    return passed


def load_candidates(path: Path) -> list[RpcEndpoint]:
    data = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(data, list):
        raise ValueError("candidate file must be a JSON array")
    return [
        RpcEndpoint(
            name=str(item.get("name") or "unnamed"),
            url=str(item.get("url") or ""),
            api_key=os.getenv(item.get("api_key_env") or "", "") or str(item.get("api_key") or ""),
            headers={str(k): str(v) for k, v in (item.get("headers") or {}).items()},
            enabled=bool(item.get("enabled", True)),
        )
        for item in data
        if isinstance(item, dict)
    ]


def probe(endpoint: RpcEndpoint, *, timeout: float, retries: int) -> dict[str, Any]:
    client = FailoverRpcClient(
        endpoints=[endpoint], chain_id=CHAIN_ID,
        timeout_seconds=timeout, max_retries=retries,
        backoff_seconds=0.1, rate_limit_backoff_seconds=0.2,
    )
    rec: dict[str, Any] = {
        "name": endpoint.name,
        "endpoint": endpoint.redacted(),
        "requests": 0,
        "latency_ms": {},
        "errors": {},
        "counts": {},
    }

    def timed(label: str, fn) -> Any:
        started = time.perf_counter()
        try:
            value = fn()
            rec["requests"] += 1
            rec["latency_ms"][label] = round((time.perf_counter() - started) * 1000, 1)
            return value
        except RpcError as exc:
            rec["requests"] += 1
            rec["latency_ms"][label] = round((time.perf_counter() - started) * 1000, 1)
            rec["errors"][label] = exc.code
            return None
        except Exception as exc:  # 网络异常统一记为 transport_error
            rec["requests"] += 1
            rec["latency_ms"][label] = round((time.perf_counter() - started) * 1000, 1)
            rec["errors"][label] = "transport_error:" + type(exc).__name__
            return None

    chain = timed("chain_id", lambda: _as_int(client.call("eth_chainId", [])))
    code = timed("get_code", lambda: client.call("eth_getCode", [DEFAULT_BSC_USD_CONTRACT, "latest"]))
    decimals = timed("decimals", lambda: _as_int(client.call(
        "eth_call", [{"to": DEFAULT_BSC_USD_CONTRACT, "data": DECIMALS_SELECTOR}, "latest"]
    )))
    head = timed("head", client.get_block_number)
    small = timed("getlogs_small", lambda: client.get_logs(
        max(0, (head or SMALL_BLOCKS) - SMALL_BLOCKS), head or SMALL_BLOCKS, [_topic(TO_ADDR)]
    )) if head else None
    wide = timed("getlogs_wide", lambda: client.get_logs(
        max(0, (head or WIDE_BLOCKS) - WIDE_BLOCKS), head or WIDE_BLOCKS, [_topic(TO_ADDR)]
    )) if head else None
    rec["counts"]["small_logs"] = len(small) if isinstance(small, list) else None
    rec["counts"]["wide_logs"] = len(wide) if isinstance(wide, list) else None

    consistent = None
    if isinstance(small, list) and small and small[0].get("transactionHash"):
        tx_hash = small[0]["transactionHash"]
        receipt = timed("receipt", lambda: client.get_receipt(tx_hash))
        consistent = bool(receipt and int(receipt.get("blockNumber", -1)) == int(small[0]["blockNumber"]))
    rec["counts"]["chain_ok"] = chain == CHAIN_ID
    rec["counts"]["token_ok"] = bool(code and code not in ("0x", "0x0") and decimals == DEFAULT_BSC_USD_DECIMALS)
    rec["counts"]["receipt_consistent"] = consistent
    rec["status"] = "ok" if not rec["errors"] else "degraded"
    return rec


def live_compare(candidates: Path, timeout: float, retries: int, report: Path | None) -> None:
    print("=== 在线对比：同一套 BSC-USDT Transfer 扫描程序 ===")
    endpoints = [e for e in load_candidates(candidates) if e.enabled]
    results = []
    for endpoint in endpoints:
        if "{API_KEY}" in endpoint.url and not endpoint.api_key:
            print("  SKIP %s (需注入 API Key，未配置)" % endpoint.name)
            results.append({"name": endpoint.name, "status": "skipped_missing_key"})
            continue
        print("  PROBE", endpoint.redacted())
        results.append(probe(endpoint, timeout=timeout, retries=retries))

    headers = ["服务商", "状态", "请求数", "链/合约", "getLogs(2块)", "getLogs(200块)",
               "receipt一致", "总延迟ms", "错误码"]
    print("\n| " + " | ".join(headers) + " |")
    print("|" + "|".join(["---"] * len(headers)) + "|")
    for rec in results:
        if rec.get("status") == "skipped_missing_key":
            print("| %s | 跳过(缺Key) | - | - | - | - | - | - | - |" % rec["name"])
            continue
        errs = ",".join("%s:%s" % (k, v) for k, v in rec["errors"].items()) or "-"
        print("| %s | %s | %d | %s/%s | %s | %s | %s | %s | %s |" % (
            rec["name"], rec["status"], rec["requests"],
            "OK" if rec["counts"]["chain_ok"] else "FAIL",
            "OK" if rec["counts"]["token_ok"] else "FAIL",
            rec["counts"]["small_logs"], rec["counts"]["wide_logs"],
            rec["counts"]["receipt_consistent"],
            sum(rec["latency_ms"].values()), errs,
        ))

    if report:
        report.write_text(json.dumps(results, ensure_ascii=False, indent=2), encoding="utf-8")
        print("\nREPORT_SAVED=%s" % report)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--live", action="store_true", help="发起真实 RPC 请求（默认只跑离线自检）")
    parser.add_argument("--candidates", type=Path, default=ROOT / "rpc_providers.example.json")
    parser.add_argument("--timeout", type=float, default=8.0)
    parser.add_argument("--retries", type=int, default=2)
    parser.add_argument("--report", type=Path, default=None)
    args = parser.parse_args()

    offline_selfcheck()
    if args.live:
        live_compare(args.candidates, args.timeout, args.retries, args.report)


if __name__ == "__main__":
    main()
