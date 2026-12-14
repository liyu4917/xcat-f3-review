# -*- coding: utf-8 -*-
"""第四刀：标准 EVM JSON-RPC 客户端，多节点配置化 + 故障切换 + 超时重试 + 限流退避。

设计原则（用户明确要求）：
- RPC URL / API Key / Chain ID 全部来自配置，绝不写死服务商（不绑定 QuickNode）。
- 标准 EVM JSON-RPC（eth_chainId / eth_blockNumber / eth_getBlockByNumber /
  eth_getLogs / eth_getTransactionReceipt / eth_call），支持 BSC（chain 56）。
- 主节点 + 备用节点按顺序故障切换；单节点超时/5xx/429 限流自动切换下一个。
- 限流(429 / -32000 rate limit)指数退避；网络错误有限重试。
- 实现 bsc_scanner.BscRpc 协议，返回结构与 web3.py 兼容（quantity 规范化为 int），
  scanner / confirmation / preflight 可无缝替换使用。
- 只读：本客户端不签名、不广播、不发送任何私钥或签名材料。
"""
from __future__ import annotations

import json
import logging
import re
import time
import urllib.error
import urllib.request
from dataclasses import dataclass, field
from typing import Any, Protocol, Sequence

from ..config import settings

log = logging.getLogger("xcat.rpc")

_ADDRESS_RE = re.compile(r"^0x[a-fA-F0-9]{40}$")
_HASH_RE = re.compile(r"^0x[a-fA-F0-9]{64}$")
_HEX_RE = re.compile(r"^0x[0-9a-fA-F]*$")

# 标准常量：BSC-USD（BEP-20）主网合约。可由配置覆盖， chain 56 时校验。
DEFAULT_BSC_USD_CONTRACT = "0x55d398326f99059fF775485246999027B3197955"
DEFAULT_BSC_USD_DECIMALS = 18
TRANSFER_TOPIC = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"
_DECIMALS_SELECTOR = "0x313ce567"


class RpcError(RuntimeError):
    def __init__(self, code: str, message: str = "rpc error"):
        super().__init__(message)
        self.code = code


@dataclass(frozen=True)
class RpcEndpoint:
    name: str
    url: str
    api_key: str = ""
    headers: dict[str, str] = field(default_factory=dict)
    enabled: bool = True

    def redacted(self) -> str:
        """日志安全：只显示 name 和 sanitized host，不显示 key/完整 URL。"""
        host = re.sub(r"^https?://", "", self.url).split("/")[0]
        return f"{self.name}@{host}"


def load_endpoints() -> list[RpcEndpoint]:
    """从配置加载 RPC 端点列表（全部配置化）。空配置时回退到旧的单 URL。"""
    raw = (getattr(settings, "BSC_RPC_ENDPOINTS", "") or "").strip()
    endpoints: list[RpcEndpoint] = []
    if raw:
        try:
            data = json.loads(raw)
        except (ValueError, TypeError):
            log.warning("BSC_RPC_ENDPOINTS is not valid JSON")
            data = []
        if isinstance(data, list):
            for item in data:
                if not isinstance(item, dict):
                    continue
                url = str(item.get("url") or "").strip()
                if not url.startswith(("http://", "https://")):
                    continue
                name = str(item.get("name") or url.split("/")[2])
                api_key = str(item.get("api_key") or "")
                headers = item.get("headers") or {}
                headers = {str(k): str(v) for k, v in headers.items()} if isinstance(headers, dict) else {}
                endpoints.append(RpcEndpoint(
                    name=name, url=url, api_key=api_key,
                    headers=headers, enabled=bool(item.get("enabled", True)),
                ))
    if not endpoints:
        # 向后兼容：单 URL 配置
        legacy = (getattr(settings, "BSC_RPC_URL", "") or "").strip()
        if legacy.startswith(("http://", "https://")):
            endpoints.append(RpcEndpoint(name="legacy", url=legacy))
    return [e for e in endpoints if e.enabled]


def _q(value: Any) -> int:
    """把 JSON-RPC quantity(hex 字符串) 规范化成 int，兼容 web3.py 返回。"""
    if isinstance(value, bool):
        raise RpcError("invalid_quantity")
    if isinstance(value, int):
        return value
    if isinstance(value, str) and _HEX_RE.fullmatch(value) and value != "0x":
        return int(value, 16)
    raise RpcError("invalid_quantity")


class FailoverRpcClient:
    """同步标准 JSON-RPC 客户端，实现 bsc_scanner.BscRpc 协议。

    故障切换顺序：endpoints 列表顺序。主节点连续失败达到阈值后切下一个；
    全部节点失败抛出 RpcError（fail-closed，绝不返回假数据）。
    """

    def __init__(
        self,
        endpoints: list[RpcEndpoint] | None = None,
        *,
        chain_id: int | None = None,
        token_contract: str = DEFAULT_BSC_USD_CONTRACT,
        token_decimals: int = DEFAULT_BSC_USD_DECIMALS,
        timeout_seconds: float | None = None,
        max_retries: int | None = None,
        backoff_seconds: float | None = None,
        rate_limit_backoff_seconds: float | None = None,
        transport=None,  # 可注入：测试用 fake call(method, params, endpoint)
    ):
        self.chain_id = chain_id if chain_id is not None else int(getattr(settings, "BSC_CHAIN_ID", 56))
        self.token_contract = token_contract
        self.token_decimals = token_decimals
        self.timeout = timeout_seconds or settings.BSC_RPC_TIMEOUT_SECONDS
        self.max_retries = max_retries if max_retries is not None else settings.BSC_RPC_MAX_RETRIES
        self.backoff = backoff_seconds if backoff_seconds is not None else settings.BSC_RPC_RETRY_BACKOFF_SECONDS
        self.rate_backoff = (
            rate_limit_backoff_seconds if rate_limit_backoff_seconds is not None
            else settings.BSC_RPC_RATE_LIMIT_BACKOFF_SECONDS
        )
        self.endpoints = endpoints if endpoints is not None else load_endpoints()
        self._transport = transport or self._http_call
        self._failed: dict[str, int] = {}
        # 验明正身缓存：绑定「节点名 + 链 + 合约 + 精度」；主备切换/失败立即失效。
        self._verify_cache: dict[str, Any] | None = None
        self._verify_ttl = int(getattr(settings, "BSC_RPC_VERIFY_CACHE_SECONDS", 86400) or 0)
        self._active_endpoint: str = ""
        self._verify_state = "never"  # never / valid / stale / failed / disabled
        if not self.endpoints:
            log.warning("no RPC endpoints configured; all calls will fail closed")

    # ---------- 传输层 ----------
    def _http_call(self, method: str, params: list[Any], endpoint: RpcEndpoint) -> Any:
        body = json.dumps(
            {"jsonrpc": "2.0", "id": 1, "method": method, "params": params},
            separators=(",", ":"),
        ).encode("utf-8")
        headers = {"Content-Type": "application/json", "Accept": "application/json"}
        headers.update(endpoint.headers)
        if endpoint.api_key:
            # 服务商常见两种注入：header X-API-KEY / URL 占位符 {API_KEY}
            headers.setdefault("X-API-KEY", endpoint.api_key)
        url = endpoint.url.replace("{API_KEY}", endpoint.api_key) if endpoint.api_key else endpoint.url
        req = urllib.request.Request(url, data=body, headers=headers, method="POST")
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                raw = resp.read(1_000_001)
        except urllib.error.HTTPError as exc:
            if exc.code == 429:
                raise RpcError("rate_limited", "http 429") from None
            if 500 <= exc.code < 600:
                raise RpcError("server_error", f"http {exc.code}") from None
            raise RpcError("http_error", f"http {exc.code}") from None
        except (urllib.error.URLError, TimeoutError, OSError):
            raise RpcError("transport_error", "transport failed") from None
        if len(raw) > 1_000_000:
            raise RpcError("response_too_large")
        try:
            payload = json.loads(raw)
        except (ValueError, UnicodeDecodeError):
            raise RpcError("invalid_json") from None
        if not isinstance(payload, dict) or payload.get("jsonrpc") != "2.0":
            raise RpcError("invalid_envelope")
        err = payload.get("error")
        if err is not None:
            msg = str(err.get("message", "")).lower() if isinstance(err, dict) else ""
            if any(k in msg for k in ("rate limit", "too many request", "throttl")):
                raise RpcError("rate_limited", "provider rate limit")
            if any(k in msg for k in ("block range", "query returned more", "result too large", "response size")):
                raise RpcError("range_limit", "provider range/result limit")
            raise RpcError("rpc_error", "provider returned error")
        if "result" not in payload:
            raise RpcError("missing_result")
        return payload["result"]

    # ---------- 带故障切换的调用 ----------
    def call(self, method: str, params: list[Any]) -> Any:
        if not self.endpoints:
            raise RpcError("no_endpoint", "no RPC endpoint configured")
        last_err: RpcError | None = None
        for endpoint in self.endpoints:
            for attempt in range(1, self.max_retries + 1):
                try:
                    result = self._transport(method, params, endpoint)
                    self._failed.pop(endpoint.name, None)
                    self._active_endpoint = endpoint.name
                    return result
                except RpcError as exc:
                    last_err = exc
                    if exc.code == "range_limit":
                        # 范围限制不是节点故障，交给上层拆区间，直接抛出
                        raise
                    self._failed[endpoint.name] = self._failed.get(endpoint.name, 0) + 1
                    if exc.code == "rate_limited":
                        time.sleep(min(self.rate_backoff * attempt, 60))
                        continue
                    if exc.code in ("transport_error", "server_error"):
                        if attempt < self.max_retries:
                            time.sleep(min(self.backoff * (2 ** (attempt - 1)), 30))
                            continue
                        break  # 该节点重试耗尽，切下一个
                    # http_error/invalid_* 等：不重试该节点，直接切下一个
                    break
            log.warning("RPC endpoint %s exhausted, failing over", endpoint.redacted())
            # 真正发生主备切换：验明正身缓存立即失效，必须在新节点重验
            self._verify_cache = None
            self._verify_state = "stale"
        raise last_err or RpcError("all_endpoints_failed")

    # ---------- BscRpc 协议实现（返回 web3 兼容结构） ----------
    def _verify_key(self) -> str:
        """缓存身份：节点集合 + 链 + 合约 + 精度。任一变化都必须重验。

        用节点集合而非"最后成功节点"：故障切换已在 call() 里显式清缓存，
        正常轮转（每次从主节点开始）不应误判为切换。
        """
        return "|".join([
            ",".join(e.name for e in self.endpoints),
            str(self.chain_id),
            self.token_contract.lower(),
            str(self.token_decimals),
        ])

    def verify_asset(self) -> None:
        if self._verify_ttl <= 0:
            self._verify_state = "disabled"
        else:
            cached = self._verify_cache
            if (cached is not None
                    and cached.get("key") == self._verify_key()
                    and time.monotonic() - float(cached.get("at", 0)) < self._verify_ttl):
                self._verify_state = "valid"
                return  # 命中缓存，省掉 3 次链上请求
            self._verify_state = "stale" if cached is not None else "never"

        try:
            chain = _q(self.call("eth_chainId", []))
            if chain != self.chain_id:
                raise RpcError("wrong_chain", "RPC not on configured chain")
            code = self.call("eth_getCode", [self.token_contract, "latest"])
            if not isinstance(code, str) or not _HEX_RE.fullmatch(code) or code in ("0x", "0x0"):
                raise RpcError("token_code_missing")
            dec = _q(self.call("eth_call", [{"to": self.token_contract, "data": _DECIMALS_SELECTOR}, "latest"]))
            if dec != self.token_decimals:
                raise RpcError("wrong_token_decimals")
        except Exception:
            self._verify_cache = None
            self._verify_state = "failed"
            raise
        if self._verify_ttl > 0:
            # call() 期间可能已切换节点，缓存 key 必须在校验完成后重算，
            # 确保绑定的是真正返回这次校验结果的那个节点。
            self._verify_cache = {"key": self._verify_key(), "at": time.monotonic()}
            self._verify_state = "valid"

    def get_block_number(self) -> int:
        return _q(self.call("eth_blockNumber", []))

    def get_block_hash(self, block_number: int) -> str:
        block = self.call("eth_getBlockByNumber", [hex(block_number), False])
        if not isinstance(block, dict) or not isinstance(block.get("hash"), str):
            raise RpcError("invalid_block")
        return block["hash"].lower()

    def get_block_timestamp(self, block_number: int) -> int:
        block = self.call("eth_getBlockByNumber", [hex(block_number), False])
        if not isinstance(block, dict):
            raise RpcError("invalid_block")
        ts = _q(block.get("timestamp"))
        if ts <= 0:
            raise RpcError("invalid_block_timestamp")
        return ts

    def get_logs(self, from_block: int, to_block: int, recipient_topics: Sequence[str]) -> list[dict[str, Any]]:
        if not recipient_topics:
            return []
        params = [{
            "fromBlock": hex(from_block),
            "toBlock": hex(to_block),
            "address": self.token_contract,
            "topics": [TRANSFER_TOPIC, None, list(recipient_topics)],
        }]
        result = self.call("eth_getLogs", params)
        if not isinstance(result, list):
            raise RpcError("invalid_logs")
        # 把 quantity 字段规范化为 int，兼容 scanner 的 int(raw_log[...])
        normalized: list[dict[str, Any]] = []
        for raw in result:
            if not isinstance(raw, dict):
                continue
            item = dict(raw)
            for key in ("blockNumber", "logIndex", "transactionIndex"):
                if key in item and item[key] is not None:
                    item[key] = _q(item[key])
            normalized.append(item)
        return normalized

    def get_receipt(self, tx_hash: str) -> dict[str, Any]:
        result = self.call("eth_getTransactionReceipt", [tx_hash])
        if not isinstance(result, dict):
            raise RpcError("invalid_receipt")
        item = dict(result)
        for key in ("status", "blockNumber", "transactionIndex"):
            if key in item and item[key] is not None:
                item[key] = _q(item[key])
        for log in item.get("logs", []) or []:
            if isinstance(log, dict):
                for key in ("blockNumber", "logIndex", "transactionIndex"):
                    if key in log and log[key] is not None:
                        log[key] = _q(log[key])
        return item

    def health(self) -> dict[str, Any]:
        """只读健康信息：chain id + 每个节点的 name（不含 URL/key）。"""
        return {
            "chain_id": self.chain_id,
            "token_contract": self.token_contract,
            "token_decimals": self.token_decimals,
            "endpoints": [e.name for e in self.endpoints],
            "active_endpoint": self._active_endpoint,
            "failover_counts": dict(self._failed),
            "verify_cache": {
                "state": self._verify_state,
                "ttl_seconds": self._verify_ttl,
                "age_seconds": (
                    round(time.monotonic() - float(self._verify_cache["at"]), 1)
                    if self._verify_cache else None
                ),
            },
        }


def build_default_rpc() -> FailoverRpcClient:
    """默认 RPC 工厂：从配置构造带故障切换的客户端（标准 EVM JSON-RPC）。"""
    return FailoverRpcClient(
        chain_id=int(getattr(settings, "BSC_CHAIN_ID", 56)),
    )
