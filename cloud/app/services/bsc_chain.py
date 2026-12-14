"""Read-only BNB Smart Chain asset verification.

This module deliberately does not sign or broadcast transactions. It uses the
Python standard library for a small, auditable JSON-RPC surface; scanner and
transaction tooling will be selected separately in later 5C-C stages.
"""
from __future__ import annotations

import asyncio
import json
import re
import urllib.error
import urllib.request
from urllib.parse import urlsplit
from dataclasses import asdict, dataclass
from typing import Any, Protocol


BSC_MAINNET_CHAIN_ID = 56
BSC_BSC_USD_CONTRACT = "0x55d398326f99059fF775485246999027B3197955"
BSC_BSC_USD_DECIMALS = 18
BSC_BSC_USD_DISPLAY_NAME = "Binance-Peg BSC-USD"
BSC_BSC_USD_SYMBOL = "BSC-USD"

_ADDRESS_RE = re.compile(r"^0x[a-fA-F0-9]{40}$")
_HEX_RE = re.compile(r"^0x[0-9a-fA-F]*$")
_DECIMALS_SELECTOR = "0x313ce567"
_NAME_SELECTOR = "0x06fdde03"
_SYMBOL_SELECTOR = "0x95d89b41"


class BscRpcError(RuntimeError):
    """Sanitized JSON-RPC or transport failure; never includes the endpoint URL."""

    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code


class RpcTransport(Protocol):
    async def call(self, method: str, params: list[Any]) -> Any: ...


class JsonRpcHttpTransport:
    """Minimal async wrapper around JSON-RPC HTTP using urllib in a worker thread."""

    def __init__(self, endpoint: str, timeout_seconds: float = 8.0):
        self._endpoint = endpoint.strip()
        parsed = urlsplit(self._endpoint)
        if parsed.scheme not in {"http", "https"} or not parsed.hostname:
            raise ValueError("BSC RPC endpoint must be an HTTP(S) URL")
        if parsed.username is not None or parsed.password is not None:
            raise ValueError("BSC RPC endpoint must not contain URL user credentials")
        if not 0 < timeout_seconds <= 60:
            raise ValueError("BSC RPC timeout must be greater than 0 and at most 60 seconds")
        self._timeout_seconds = timeout_seconds

    async def call(self, method: str, params: list[Any]) -> Any:
        if not self._endpoint:
            raise BscRpcError("rpc_not_configured", "BSC RPC endpoint is not configured")
        return await asyncio.to_thread(self._call_sync, method, params)

    def _call_sync(self, method: str, params: list[Any]) -> Any:
        body = json.dumps(
            {"jsonrpc": "2.0", "id": 1, "method": method, "params": params},
            separators=(",", ":"),
        ).encode("utf-8")
        request = urllib.request.Request(
            self._endpoint,
            data=body,
            headers={"Content-Type": "application/json", "Accept": "application/json"},
            method="POST",
        )
        try:
            with urllib.request.urlopen(request, timeout=self._timeout_seconds) as response:
                raw = response.read(1_000_001)
        except urllib.error.HTTPError as exc:
            raise BscRpcError("rpc_http_error", f"BSC RPC returned HTTP {exc.code}") from None
        except (urllib.error.URLError, TimeoutError, OSError):
            raise BscRpcError("rpc_transport_error", "BSC RPC request failed or timed out") from None

        if len(raw) > 1_000_000:
            raise BscRpcError("rpc_response_too_large", "BSC RPC response exceeded the size limit")
        try:
            payload = json.loads(raw)
        except (UnicodeDecodeError, json.JSONDecodeError):
            raise BscRpcError("rpc_invalid_json", "BSC RPC returned invalid JSON") from None
        if not isinstance(payload, dict) or payload.get("jsonrpc") != "2.0" or payload.get("id") != 1:
            raise BscRpcError("rpc_invalid_envelope", "BSC RPC returned an invalid JSON-RPC envelope")
        if payload.get("error") is not None:
            # Do not reflect provider-supplied error text or codes into API output.
            raise BscRpcError("rpc_execution_error", "BSC RPC reported an execution error")
        if "result" not in payload:
            raise BscRpcError("rpc_missing_result", "BSC RPC response has no result")
        return payload["result"]


@dataclass(frozen=True)
class BscAssetHealth:
    status: str
    chain_id: int
    token_contract: str
    display_name: str
    token_symbol: str
    decimals: int
    bytecode_size: int
    onchain_name: str | None
    onchain_symbol: str | None

    def as_dict(self) -> dict[str, Any]:
        return asdict(self)


def _parse_hex_quantity(value: Any, field: str) -> int:
    if not isinstance(value, str) or not _HEX_RE.fullmatch(value) or value == "0x":
        raise BscRpcError("rpc_invalid_quantity", f"BSC RPC returned invalid {field}")
    try:
        return int(value, 16)
    except ValueError:
        raise BscRpcError("rpc_invalid_quantity", f"BSC RPC returned invalid {field}") from None


def _decode_abi_string(value: Any) -> str | None:
    if not isinstance(value, str) or not _HEX_RE.fullmatch(value) or value == "0x":
        return None
    raw = bytes.fromhex(value[2:])
    # Standard ABI dynamic string: offset word, length word, UTF-8 bytes.
    if len(raw) >= 64:
        offset = int.from_bytes(raw[:32], "big")
        if offset + 32 <= len(raw):
            length = int.from_bytes(raw[offset:offset + 32], "big")
            start = offset + 32
            if length <= len(raw) - start:
                try:
                    return raw[start:start + length].decode("utf-8").rstrip("\x00") or None
                except UnicodeDecodeError:
                    return None
    # Some older ERC-20 contracts return bytes32 for name/symbol.
    if len(raw) == 32:
        try:
            return raw.rstrip(b"\x00").decode("utf-8") or None
        except UnicodeDecodeError:
            return None
    return None


class BscAssetVerifier:
    """Verifies the configured BSC mainnet and the exact approved token contract."""

    def __init__(
        self,
        transport: RpcTransport,
        *,
        expected_chain_id: int = BSC_MAINNET_CHAIN_ID,
        token_contract: str = BSC_BSC_USD_CONTRACT,
        expected_decimals: int = BSC_BSC_USD_DECIMALS,
    ):
        if not _ADDRESS_RE.fullmatch(token_contract):
            raise ValueError("token_contract must be a 20-byte EVM address")
        self._transport = transport
        self._expected_chain_id = expected_chain_id
        self._token_contract = token_contract
        self._expected_decimals = expected_decimals

    async def verify(self) -> BscAssetHealth:
        chain_hex = await self._transport.call("eth_chainId", [])
        chain_id = _parse_hex_quantity(chain_hex, "chainId")
        if chain_id != self._expected_chain_id:
            raise BscRpcError("wrong_chain", "RPC endpoint is not connected to BNB Smart Chain mainnet")

        code = await self._transport.call(
            "eth_getCode", [self._token_contract, "latest"]
        )
        if (
            not isinstance(code, str)
            or not _HEX_RE.fullmatch(code)
            or code in {"0x", "0x0"}
            or len(code[2:]) % 2 != 0
        ):
            raise BscRpcError("token_code_missing", "Approved token contract has no deployed bytecode")
        bytecode_size = (len(code) - 2) // 2
        if bytecode_size <= 0:
            raise BscRpcError("token_code_missing", "Approved token contract has no deployed bytecode")

        decimals_result = await self._transport.call(
            "eth_call",
            [{"to": self._token_contract, "data": _DECIMALS_SELECTOR}, "latest"],
        )
        decimals = _parse_hex_quantity(decimals_result, "token decimals")
        if decimals != self._expected_decimals:
            raise BscRpcError("wrong_token_decimals", "Approved token contract decimals do not match the configured asset")

        # name()/symbol() are diagnostic metadata only. BscScan notes that its
        # display label may differ from the contract's own name/symbol functions.
        onchain_name = await self._optional_string_call(_NAME_SELECTOR)
        onchain_symbol = await self._optional_string_call(_SYMBOL_SELECTOR)

        return BscAssetHealth(
            status="ready",
            chain_id=chain_id,
            token_contract=self._token_contract,
            display_name=BSC_BSC_USD_DISPLAY_NAME,
            token_symbol=BSC_BSC_USD_SYMBOL,
            decimals=decimals,
            bytecode_size=bytecode_size,
            onchain_name=onchain_name,
            onchain_symbol=onchain_symbol,
        )

    async def _optional_string_call(self, selector: str) -> str | None:
        try:
            result = await self._transport.call(
                "eth_call",
                [{"to": self._token_contract, "data": selector}, "latest"],
            )
        except BscRpcError:
            return None
        return _decode_abi_string(result)
