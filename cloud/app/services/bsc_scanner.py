"""Read-only BSC BEP-20 Transfer scanner.

The scanner owns no signing keys and never broadcasts transactions. The caller
owns the psycopg2 transaction boundary; run_once() does not commit.
"""
from __future__ import annotations

import json
import logging
import re
import uuid
from dataclasses import dataclass
from typing import Any, Protocol, Sequence

from psycopg2.extras import Json
from web3 import HTTPProvider, Web3
from web3.middleware import ExtraDataToPOAMiddleware


logger = logging.getLogger(__name__)

BSC_CHAIN_ID = 56
BSC_BSC_USD_CONTRACT = "0x55d398326f99059fF775485246999027B3197955"
BSC_BSC_USD_DECIMALS = 18
TRANSFER_TOPIC = Web3.to_hex(Web3.keccak(text="Transfer(address,address,uint256)")).lower()
_ADDRESS_RE = re.compile(r"^0x[a-fA-F0-9]{40}$")
_HASH_RE = re.compile(r"^0x[a-fA-F0-9]{64}$")

_DECIMALS_ABI = [
    {
        "inputs": [],
        "name": "decimals",
        "outputs": [{"internalType": "uint8", "name": "", "type": "uint8"}],
        "stateMutability": "view",
        "type": "function",
    }
]


class ScannerError(RuntimeError):
    def __init__(self, code: str, message: str = "BSC scanner operation failed"):
        super().__init__(message)
        self.code = code


class RangeLimitError(ScannerError):
    pass


class DeepReorgError(ScannerError):
    pass


class BscRpc(Protocol):
    def verify_asset(self) -> None: ...
    def get_block_number(self) -> int: ...
    def get_block_hash(self, block_number: int) -> str: ...
    def get_block_timestamp(self, block_number: int) -> int: ...
    def get_logs(
        self, from_block: int, to_block: int, recipient_topics: Sequence[str]
    ) -> list[dict[str, Any]]: ...
    def get_receipt(self, tx_hash: str) -> dict[str, Any]: ...


class Web3BscRpc:
    """web3.py adapter for BSC read-only JSON-RPC calls."""

    def __init__(
        self,
        endpoint: str,
        *,
        timeout_seconds: float = 8.0,
        chain_id: int = BSC_CHAIN_ID,
        token_contract: str = BSC_BSC_USD_CONTRACT,
        token_decimals: int = BSC_BSC_USD_DECIMALS,
    ):
        if not endpoint.strip():
            raise ValueError("BSC RPC endpoint is required")
        if not 0 < timeout_seconds <= 60:
            raise ValueError("timeout_seconds must be greater than 0 and at most 60")
        if not _ADDRESS_RE.fullmatch(token_contract):
            raise ValueError("token_contract must be a 20-byte EVM address")
        self.chain_id = chain_id
        self.token_contract = Web3.to_checksum_address(token_contract)
        self.token_decimals = token_decimals
        self.web3 = Web3(
            HTTPProvider(endpoint, request_kwargs={"timeout": timeout_seconds})
        )
        # BNB Smart Chain block headers can carry extraData beyond the
        # Ethereum 32-byte field limit.
        self.web3.middleware_onion.inject(ExtraDataToPOAMiddleware, layer=0)
        self.token = self.web3.eth.contract(
            address=self.token_contract, abi=_DECIMALS_ABI
        )

    def verify_asset(self) -> None:
        try:
            if int(self.web3.eth.chain_id) != self.chain_id:
                raise ScannerError("wrong_chain", "RPC endpoint is not connected to BSC mainnet")
            code = self.web3.eth.get_code(self.token_contract)
            if not code:
                raise ScannerError("token_code_missing", "Approved token contract has no bytecode")
            decimals = int(self.token.functions.decimals().call())
            if decimals != self.token_decimals:
                raise ScannerError("wrong_token_decimals", "Approved token decimals mismatch")
        except ScannerError:
            raise
        except Exception:
            raise ScannerError("asset_verification_failed") from None

    def get_block_number(self) -> int:
        try:
            return int(self.web3.eth.block_number)
        except Exception:
            raise ScannerError("rpc_block_number_failed") from None

    def get_block_hash(self, block_number: int) -> str:
        try:
            block = self.web3.eth.get_block(block_number)
            return _to_hex(block["hash"]).lower()
        except Exception:
            raise ScannerError("rpc_block_hash_failed") from None

    def get_block_timestamp(self, block_number: int) -> int:
        try:
            block = self.web3.eth.get_block(block_number)
            timestamp = int(block["timestamp"])
            if timestamp <= 0:
                raise ValueError("invalid block timestamp")
            return timestamp
        except Exception:
            raise ScannerError("rpc_block_timestamp_failed") from None

    def get_logs(
        self, from_block: int, to_block: int, recipient_topics: Sequence[str]
    ) -> list[dict[str, Any]]:
        if not recipient_topics:
            return []
        filter_params = {
            "fromBlock": from_block,
            "toBlock": to_block,
            "address": self.token_contract,
            "topics": [TRANSFER_TOPIC, None, list(recipient_topics)],
        }
        try:
            return list(self.web3.eth.get_logs(filter_params))
        except Exception as exc:
            if _is_range_limit_error(exc):
                raise RangeLimitError("rpc_range_limit") from None
            raise ScannerError("rpc_get_logs_failed") from None

    def get_receipt(self, tx_hash: str) -> dict[str, Any]:
        try:
            return dict(self.web3.eth.get_transaction_receipt(tx_hash))
        except Exception:
            raise ScannerError("rpc_receipt_unavailable") from None


@dataclass(frozen=True)
class ScannerConfig:
    chain_id: int = BSC_CHAIN_ID
    token_contract: str = BSC_BSC_USD_CONTRACT
    token_decimals: int = BSC_BSC_USD_DECIMALS
    max_block_range: int = 1000
    address_batch_size: int = 100
    checkpoint_interval: int = 32
    max_checkpoints: int = 512

    def __post_init__(self):
        if not _ADDRESS_RE.fullmatch(self.token_contract):
            raise ValueError("token_contract must be a 20-byte EVM address")
        object.__setattr__(self, "token_contract", Web3.to_checksum_address(self.token_contract))
        if self.max_block_range < 1:
            raise ValueError("max_block_range must be >= 1")
        if self.address_batch_size < 1:
            raise ValueError("address_batch_size must be >= 1")
        if self.checkpoint_interval < 1:
            raise ValueError("checkpoint_interval must be >= 1")
        if self.max_checkpoints < 2:
            raise ValueError("max_checkpoints must be >= 2")


@dataclass(frozen=True)
class TransferEvidence:
    payment_intent_id: str
    chain_id: int
    tx_hash: str
    log_index: int
    token_contract: str
    from_address: str
    to_address: str
    amount_atomic: str
    block_number: int
    block_hash: str
    receipt_status: int


def _to_hex(value: Any) -> str:
    if isinstance(value, str):
        return value if value.startswith("0x") else "0x" + value
    return Web3.to_hex(value)


def _is_range_limit_error(exc: Exception) -> bool:
    message = str(exc).lower()
    return any(
        marker in message
        for marker in (
            "block range",
            "too many results",
            "query returned more",
            "response size",
            "range limit",
            "limit exceeded",
        )
    )


def _address_topic(address: str) -> str:
    if not _ADDRESS_RE.fullmatch(address):
        raise ValueError("invalid watched EVM address")
    return "0x" + ("0" * 24) + address[2:].lower()


def _topic_address(topic: Any) -> str:
    raw = _to_hex(topic).lower()
    if len(raw) != 66:
        raise ScannerError("invalid_transfer_topic")
    return Web3.to_checksum_address("0x" + raw[-40:])


def _decode_transfer_log(
    raw_log: dict[str, Any],
    *,
    intent_by_address: dict[str, str],
    chain_id: int,
    token_contract: str,
    rpc: BscRpc,
    receipt_cache: dict[str, dict[str, Any]],
) -> TransferEvidence | None:
    log_address = Web3.to_checksum_address(raw_log["address"])
    if log_address.lower() != token_contract.lower():
        return None
    topics = raw_log.get("topics") or []
    if len(topics) != 3 or _to_hex(topics[0]).lower() != TRANSFER_TOPIC:
        return None

    from_address = _topic_address(topics[1])
    to_address = _topic_address(topics[2])
    intent_id = intent_by_address.get(to_address.lower())
    if intent_id is None:
        return None

    amount_atomic = int(_to_hex(raw_log["data"]), 16)
    if amount_atomic <= 0:
        return None

    tx_hash = _to_hex(raw_log["transactionHash"]).lower()
    block_hash = _to_hex(raw_log["blockHash"]).lower()
    if not _HASH_RE.fullmatch(tx_hash) or not _HASH_RE.fullmatch(block_hash):
        raise ScannerError("invalid_log_hash")

    block_number = int(raw_log["blockNumber"])
    log_index = int(raw_log["logIndex"])
    if block_number < 0 or log_index < 0:
        raise ScannerError("invalid_log_position")

    if bool(raw_log.get("removed", False)):
        return None

    receipt = receipt_cache.get(tx_hash)
    if receipt is None:
        receipt = rpc.get_receipt(tx_hash)
        receipt_cache[tx_hash] = receipt

    receipt_status = int(receipt.get("status", 0))
    receipt_block_hash = _to_hex(receipt.get("blockHash", "0x")).lower()
    receipt_tx_hash = receipt.get("transactionHash")
    if (
        receipt_status != 1
        or receipt_block_hash != block_hash
        or int(receipt.get("blockNumber", -1)) != block_number
        or (
            receipt_tx_hash is not None
            and _to_hex(receipt_tx_hash).lower() != tx_hash
        )
    ):
        raise ScannerError("receipt_not_canonical_success")

    matched_receipt_log = False
    for receipt_log in receipt.get("logs", []):
        if int(receipt_log.get("logIndex", -1)) != log_index:
            continue
        if (
            receipt_log.get("transactionHash") is not None
            and _to_hex(receipt_log["transactionHash"]).lower() != tx_hash
        ):
            continue
        if (
            receipt_log.get("blockHash") is not None
            and _to_hex(receipt_log["blockHash"]).lower() != block_hash
        ):
            continue
        if (
            receipt_log.get("blockNumber") is not None
            and int(receipt_log["blockNumber"]) != block_number
        ):
            continue
        if Web3.to_checksum_address(receipt_log["address"]).lower() != token_contract.lower():
            continue
        receipt_topics = receipt_log.get("topics") or []
        if len(receipt_topics) != 3 or _to_hex(receipt_topics[0]).lower() != TRANSFER_TOPIC:
            continue
        if (
            _topic_address(receipt_topics[1]).lower() != from_address.lower()
            or _topic_address(receipt_topics[2]).lower() != to_address.lower()
        ):
            continue
        if int(_to_hex(receipt_log["data"]), 16) != amount_atomic:
            continue
        matched_receipt_log = True
        break

    if not matched_receipt_log:
        raise ScannerError("receipt_transfer_log_mismatch")

    return TransferEvidence(
        payment_intent_id=intent_id,
        chain_id=chain_id,
        tx_hash=tx_hash,
        log_index=log_index,
        token_contract=token_contract,
        from_address=from_address,
        to_address=to_address,
        amount_atomic=str(amount_atomic),
        block_number=block_number,
        block_hash=block_hash,
        receipt_status=receipt_status,
    )


class BscTransferScanner:
    """Scans one bounded BSC block range per call; caller owns commit/rollback."""

    def __init__(self, rpc: BscRpc, config: ScannerConfig | None = None):
        self.rpc = rpc
        self.config = config or ScannerConfig()

    def run_once(self, conn) -> dict[str, Any]:
        """Scan one block range under a transaction-scoped PostgreSQL advisory lock.

        The caller must commit the connection after a successful return, or roll
        it back on a database/programming exception. This makes the service
        compatible with the rollback-isolated PostgreSQL test harness.
        """
        lock_key = f"xcat:bsc-scanner:{self.config.chain_id}:{self.config.token_contract.lower()}"
        with conn.cursor() as cur:
            cur.execute(
                "SELECT pg_try_advisory_xact_lock(hashtextextended(%s, 0))",
                (lock_key,),
            )
            acquired = bool(cur.fetchone()[0])
        if not acquired:
            return {"status": "locked", "scanned_blocks": 0, "transfers": 0}

        # Only expected chain/RPC errors are converted to an operational result.
        # Database errors and integrity conflicts must propagate so the caller
        # rolls back all partial inserts and cursor changes.
        try:
            self.rpc.verify_asset()
            head = int(self.rpc.get_block_number())
            if head < 0:
                raise ScannerError("invalid_chain_head")
            # Pin the canonical chain head for this bounded scan. A reorg while
            # logs/receipts/checkpoints are being fetched must not mix evidence
            # from two different chain views in one committed cursor advance.
            pinned_head_hash = self.rpc.get_block_hash(head)
            if not _HASH_RE.fullmatch(pinned_head_hash):
                raise ScannerError("invalid_chain_head_hash")

            cursor = self._load_cursor(conn)
            intents = self._load_intents(conn)
            if not intents:
                return {"status": "no_intents", "head": head, "scanned_blocks": 0, "transfers": 0}

            if cursor is not None:
                reorg = self._check_and_rewind_reorg(conn, cursor, head)
                if reorg["status"] == "deep_reorg_pause":
                    return reorg
                cursor = self._load_cursor(conn)

            from_block = self._choose_start_block(cursor, intents)
            if from_block > head:
                return {
                    "status": "caught_up",
                    "head": head,
                    "cursor": cursor[0] if cursor else None,
                    "scanned_blocks": 0,
                    "transfers": 0,
                }

            range_size = self.config.max_block_range
            while True:
                to_block = min(from_block + range_size - 1, head)
                watch_intents = [
                    row for row in intents
                    if int(row["scan_from_block"]) <= to_block
                    and row["status"] != "rejected"
                ]
                try:
                    evidence = self._fetch_range(from_block, to_block, watch_intents)
                    break
                except RangeLimitError:
                    if range_size <= 1:
                        self._record_event(
                            conn, "rpc_error", None,
                            {"reason": "range_limit_at_single_block", "from_block": from_block},
                        )
                        return {
                            "status": "rpc_error",
                            "reason": "range_limit",
                            "scanned_blocks": 0,
                            "transfers": 0,
                        }
                    range_size = max(1, range_size // 2)
                    self._record_event(
                        conn, "range_retry", None,
                        {"from_block": from_block, "new_range_size": range_size},
                    )

            end_hash = self.rpc.get_block_hash(to_block)
            if not _HASH_RE.fullmatch(end_hash):
                raise ScannerError("invalid_end_block_hash")
            checkpoint_hashes = self._get_checkpoint_hashes(from_block, to_block)
            final_head_hash = self.rpc.get_block_hash(head)
            if final_head_hash.lower() != pinned_head_hash.lower():
                raise ScannerError("chain_changed_during_scan")
        except ScannerError as exc:
            self._record_event(conn, "rpc_error", None, {"reason": exc.code})
            return {
                "status": "rpc_error",
                "reason": exc.code,
                "scanned_blocks": 0,
                "transfers": 0,
            }

        # Persistence is deliberately outside the expected-RPC-error handler.
        # A database or identity conflict here must abort the caller transaction.
        self._persist_range(
            conn,
            from_block=from_block,
            to_block=to_block,
            end_hash=end_hash,
            checkpoint_hashes=checkpoint_hashes,
            watch_intents=watch_intents,
            transfers=evidence,
        )
        return {
            "status": "scanned",
            "from_block": from_block,
            "to_block": to_block,
            "scanned_blocks": to_block - from_block + 1,
            "transfers": len(evidence),
            "head": head,
        }

    def _load_cursor(self, conn):
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT last_scanned_block, last_scanned_block_hash
                FROM payment_scan_cursors
                WHERE chain_id=%s AND token_contract=%s
                """,
                (self.config.chain_id, self.config.token_contract),
            )
            return cur.fetchone()

    def _load_intents(self, conn):
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT id, receive_address, scan_from_block, scan_through_block, status
                FROM payment_intents
                WHERE chain_id=%s AND token_contract=%s AND status <> 'rejected'
                ORDER BY scan_from_block, created_at, id
                """,
                (self.config.chain_id, self.config.token_contract),
            )
            rows = cur.fetchall()
        return [
            {
                "id": str(row[0]),
                "receive_address": Web3.to_checksum_address(row[1]),
                "scan_from_block": int(row[2]),
                "scan_through_block": None if row[3] is None else int(row[3]),
                "status": row[4],
            }
            for row in rows
        ]

    def _choose_start_block(self, cursor, intents) -> int:
        if cursor is None:
            return min(int(row["scan_from_block"]) for row in intents)
        last_scanned = int(cursor[0])
        start = last_scanned + 1
        uncovered = [
            int(row["scan_from_block"])
            for row in intents
            if row["scan_through_block"] is None
            and int(row["scan_from_block"]) <= last_scanned
        ]
        if uncovered:
            start = min(start, min(uncovered))
        return start

    def _fetch_range(self, from_block, to_block, watch_intents):
        intent_by_address = {
            row["receive_address"].lower(): row["id"] for row in watch_intents
        }
        addresses = list(intent_by_address.keys())
        evidence: list[TransferEvidence] = []
        receipt_cache: dict[str, dict[str, Any]] = {}

        for offset in range(0, len(addresses), self.config.address_batch_size):
            batch = addresses[offset:offset + self.config.address_batch_size]
            topics = [_address_topic(address) for address in batch]
            raw_logs = self.rpc.get_logs(from_block, to_block, topics)
            for raw_log in raw_logs:
                transfer = _decode_transfer_log(
                    raw_log,
                    intent_by_address=intent_by_address,
                    chain_id=self.config.chain_id,
                    token_contract=self.config.token_contract,
                    rpc=self.rpc,
                    receipt_cache=receipt_cache,
                )
                if transfer is not None:
                    evidence.append(transfer)
        return evidence

    def _get_checkpoint_hashes(self, from_block, to_block):
        checkpoints = set(
            block
            for block in range(from_block, to_block + 1)
            if block % self.config.checkpoint_interval == 0
        )
        checkpoints.add(to_block)
        return {
            block: self.rpc.get_block_hash(block)
            for block in sorted(checkpoints)
        }

    def _check_and_rewind_reorg(self, conn, cursor, head):
        last_block, stored_hash = int(cursor[0]), cursor[1]
        if not stored_hash:
            return {"status": "ok"}
        if head >= last_block:
            canonical_hash = self.rpc.get_block_hash(last_block)
            if canonical_hash.lower() == stored_hash.lower():
                return {"status": "ok"}

        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT block_number, block_hash
                FROM payment_scan_checkpoints
                WHERE chain_id=%s AND token_contract=%s
                  AND block_number < %s AND block_number <= %s
                ORDER BY block_number DESC
                LIMIT %s
                """,
                (
                    self.config.chain_id,
                    self.config.token_contract,
                    last_block,
                    head,
                    self.config.max_checkpoints,
                ),
            )
            checkpoints = cur.fetchall()

        ancestor = None
        for block_number, block_hash in checkpoints:
            if self.rpc.get_block_hash(int(block_number)).lower() == block_hash.lower():
                ancestor = (int(block_number), block_hash)
                break

        if ancestor is None:
            self._record_event(
                conn,
                "deep_reorg_pause",
                last_block,
                {"reason": "no_common_ancestor_within_checkpoint_window"},
            )
            return {"status": "deep_reorg_pause", "last_scanned_block": last_block}

        ancestor_block, ancestor_hash = ancestor
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE payment_transfers
                SET transfer_status='reorged',
                    confirmations=0,
                    confirmed_at=NULL,
                    reorged_at=now()
                WHERE chain_id=%s AND token_contract=%s
                  AND block_number > %s
                  AND transfer_status <> 'reorged'
                """,
                (self.config.chain_id, self.config.token_contract, ancestor_block),
            )
            affected_transfers = cur.rowcount
            cur.execute(
                """
                UPDATE payment_intents
                SET scan_through_block = CASE
                    WHEN scan_from_block > %s THEN NULL
                    WHEN scan_through_block IS NULL THEN NULL
                    ELSE LEAST(scan_through_block, %s)
                END,
                updated_at=now()
                WHERE chain_id=%s AND token_contract=%s
                """,
                (
                    ancestor_block,
                    ancestor_block,
                    self.config.chain_id,
                    self.config.token_contract,
                ),
            )
            cur.execute(
                """
                UPDATE payment_scan_cursors
                SET last_scanned_block=%s, last_scanned_block_hash=%s, updated_at=now()
                WHERE chain_id=%s AND token_contract=%s
                """,
                (
                    ancestor_block,
                    ancestor_hash,
                    self.config.chain_id,
                    self.config.token_contract,
                ),
            )
            cur.execute(
                """
                DELETE FROM payment_scan_checkpoints
                WHERE chain_id=%s AND token_contract=%s AND block_number > %s
                """,
                (self.config.chain_id, self.config.token_contract, ancestor_block),
            )
        self._record_event(
            conn,
            "reorg_detected",
            ancestor_block,
            {
                "previous_cursor": last_block,
                "common_ancestor": ancestor_block,
                "reorged_transfers": affected_transfers,
            },
        )
        return {"status": "rewound", "common_ancestor": ancestor_block}

    def _persist_range(
        self,
        conn,
        *,
        from_block,
        to_block,
        end_hash,
        checkpoint_hashes,
        watch_intents,
        transfers,
    ):
        with conn.cursor() as cur:
            for transfer in transfers:
                cur.execute(
                    """
                    INSERT INTO payment_transfers (
                        payment_intent_id, chain_id, tx_hash, log_index,
                        token_contract, from_address, to_address, amount_atomic,
                        block_number, block_hash, receipt_status
                    ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                    ON CONFLICT (chain_id, tx_hash, log_index)
                    DO UPDATE SET
                        block_number=EXCLUDED.block_number,
                        block_hash=EXCLUDED.block_hash,
                        transfer_status='observed',
                        block_timestamp=NULL,
                        confirmations=0,
                        confirmed_at=NULL,
                        reorged_at=NULL,
                        observed_at=now()
                    WHERE payment_transfers.transfer_status='reorged'
                      AND payment_transfers.payment_intent_id=EXCLUDED.payment_intent_id
                      AND payment_transfers.to_address=EXCLUDED.to_address
                    """,
                    (
                        transfer.payment_intent_id,
                        transfer.chain_id,
                        transfer.tx_hash,
                        transfer.log_index,
                        transfer.token_contract,
                        transfer.from_address,
                        transfer.to_address,
                        transfer.amount_atomic,
                        transfer.block_number,
                        transfer.block_hash,
                        transfer.receipt_status,
                    ),
                )
                cur.execute(
                    """
                    SELECT payment_intent_id, token_contract, from_address,
                           to_address, amount_atomic, block_hash, transfer_status
                    FROM payment_transfers
                    WHERE chain_id=%s AND tx_hash=%s AND log_index=%s
                    """,
                    (transfer.chain_id, transfer.tx_hash, transfer.log_index),
                )
                existing = cur.fetchone()
                if existing is None:
                    raise ScannerError("transfer_upsert_missing")
                expected = (
                    transfer.payment_intent_id,
                    transfer.token_contract,
                    transfer.from_address,
                    transfer.to_address,
                    transfer.amount_atomic,
                )
                actual = (
                    str(existing[0]),
                    existing[1],
                    existing[2],
                    existing[3],
                    str(existing[4]),
                )
                if actual != expected:
                    raise ScannerError("transfer_identity_conflict")
                if existing[5].lower() != transfer.block_hash.lower() and existing[6] != "reorged":
                    raise ScannerError("transfer_block_hash_conflict")

            intent_ids = [row["id"] for row in watch_intents]
            if intent_ids:
                cur.execute(
                    """
                    UPDATE payment_intents
                    SET scan_through_block = GREATEST(
                            COALESCE(scan_through_block, scan_from_block),
                            %s
                        ),
                        updated_at=now()
                    WHERE id = ANY(%s::uuid[])
                      AND scan_from_block <= %s
                    """,
                    (to_block, intent_ids, to_block),
                )

            cur.execute(
                """
                INSERT INTO payment_scan_cursors (
                    chain_id, token_contract, last_scanned_block,
                    last_scanned_block_hash, updated_at
                ) VALUES (%s,%s,%s,%s,now())
                ON CONFLICT (chain_id, token_contract)
                DO UPDATE SET
                    last_scanned_block=EXCLUDED.last_scanned_block,
                    last_scanned_block_hash=EXCLUDED.last_scanned_block_hash,
                    updated_at=now()
                """,
                (
                    self.config.chain_id,
                    self.config.token_contract,
                    to_block,
                    end_hash,
                ),
            )

            for block_number, block_hash in checkpoint_hashes.items():
                cur.execute(
                    """
                    INSERT INTO payment_scan_checkpoints (
                        chain_id, token_contract, block_number, block_hash
                    ) VALUES (%s,%s,%s,%s)
                    ON CONFLICT (chain_id, token_contract, block_number)
                    DO UPDATE SET block_hash=EXCLUDED.block_hash, created_at=now()
                    """,
                    (
                        self.config.chain_id,
                        self.config.token_contract,
                        block_number,
                        block_hash,
                    ),
                )

            cur.execute(
                """
                DELETE FROM payment_scan_checkpoints
                WHERE chain_id=%s AND token_contract=%s
                  AND block_number < (
                    SELECT COALESCE(
                        (SELECT block_number
                         FROM payment_scan_checkpoints
                         WHERE chain_id=%s AND token_contract=%s
                         ORDER BY block_number DESC
                         OFFSET %s LIMIT 1),
                        0
                    )
                  )
                """,
                (
                    self.config.chain_id,
                    self.config.token_contract,
                    self.config.chain_id,
                    self.config.token_contract,
                    max(0, self.config.max_checkpoints - 1),
                ),
            )

        self._record_event(
            conn,
            "scanner_completed",
            to_block,
            {
                "from_block": from_block,
                "to_block": to_block,
                "transfer_count": len(transfers),
                "watched_address_count": len(watch_intents),
            },
        )

    def _record_event(self, conn, event_type, block_number, details):
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO payment_scan_events (
                    chain_id, token_contract, event_type, block_number, details
                ) VALUES (%s,%s,%s,%s,%s)
                """,
                (
                    self.config.chain_id,
                    self.config.token_contract,
                    event_type,
                    block_number,
                    Json(details),
                ),
            )
