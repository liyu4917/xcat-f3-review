"""BSC Transfer confirmation and intent aggregation worker.

This service reads scanner-verified Transfer evidence, rechecks canonical block
hashes/timestamps, and updates confirmation metadata. It never marks orders paid
and never grants subscriptions; C4-C owns atomic settlement.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import re
from typing import Any, Protocol

from psycopg2.extras import Json

from .bsc_scanner import (
    BSC_BSC_USD_CONTRACT,
    BSC_CHAIN_ID,
    ScannerError,
)


class ConfirmationRpc(Protocol):
    def verify_asset(self) -> None: ...
    def get_block_number(self) -> int: ...
    def get_block_hash(self, block_number: int) -> str: ...
    def get_block_timestamp(self, block_number: int) -> int: ...


_HASH_RE = re.compile(r"^0x[a-fA-F0-9]{64}$")


@dataclass(frozen=True)
class ConfirmationConfig:
    chain_id: int = BSC_CHAIN_ID
    token_contract: str = BSC_BSC_USD_CONTRACT
    batch_size: int = 100

    def __post_init__(self):
        if self.chain_id != BSC_CHAIN_ID:
            raise ValueError("confirmation worker only supports BSC mainnet")
        if (
            not isinstance(self.token_contract, str)
            or self.token_contract.lower() != BSC_BSC_USD_CONTRACT.lower()
        ):
            raise ValueError("confirmation worker only supports approved BSC-USD contract")
        if self.batch_size < 1 or self.batch_size > 1000:
            raise ValueError("batch_size must be between 1 and 1000")


class BscPaymentConfirmationProcessor:
    """Process one bounded batch; caller owns commit/rollback."""

    def __init__(
        self,
        rpc: ConfirmationRpc,
        config: ConfirmationConfig | None = None,
    ):
        self.rpc = rpc
        self.config = config or ConfirmationConfig()

    def run_once(self, conn) -> dict[str, Any]:
        lock_key = (
            f"xcat:bsc-confirmation:{self.config.chain_id}:"
            f"{self.config.token_contract.lower()}"
        )
        with conn.cursor() as cur:
            cur.execute(
                "SELECT pg_try_advisory_lock(hashtextextended(%s, 0))",
                (lock_key,),
            )
            acquired = bool(cur.fetchone()[0])
        if not acquired:
            return {"status": "locked", "intents": 0, "transfers": 0}
        try:
            return self._run_locked(conn)
        finally:
            # Release the session-level lock even when a DB statement aborted a txn.
            try:
                with conn.cursor() as cur:
                    cur.execute(
                        "SELECT pg_advisory_unlock(hashtextextended(%s, 0))",
                        (lock_key,),
                    )
                    cur.fetchone()
            except Exception:
                conn.rollback()
                with conn.cursor() as cur:
                    cur.execute(
                        "SELECT pg_advisory_unlock(hashtextextended(%s, 0))",
                        (lock_key,),
                    )
                    cur.fetchone()

    def _run_locked(self, conn) -> dict[str, Any]:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT id, expected_amount_atomic, required_confirmations,
                       expires_at, status
                FROM payment_intents
                WHERE chain_id=%s AND token_contract=%s
                  AND (
                    status IN ('created','broadcasting','confirming','underpaid')
                    OR (
                        status IN ('expired','reorged')
                        AND EXISTS (
                            SELECT 1 FROM payment_transfers t
                            WHERE t.payment_intent_id=payment_intents.id
                              AND t.transfer_status IN ('observed','confirming','confirmed')
                        )
                    )
                  )
                ORDER BY updated_at, id
                LIMIT %s
                """,
                (
                    self.config.chain_id,
                    self.config.token_contract,
                    self.config.batch_size,
                ),
            )
            intent_rows = cur.fetchall()
            intent_ids = [str(row[0]) for row in intent_rows]
            if not intent_ids:
                return {"status": "no_work", "intents": 0, "transfers": 0}

            cur.execute(
                """
                SELECT id, payment_intent_id, block_number, block_hash,
                       transfer_status, block_timestamp
                FROM payment_transfers
                WHERE payment_intent_id = ANY(%s::uuid[])
                  AND chain_id=%s AND token_contract=%s
                  AND transfer_status <> 'rejected'
                ORDER BY payment_intent_id, block_number, id
                """,
                (intent_ids, self.config.chain_id, self.config.token_contract),
            )
            transfer_rows = cur.fetchall()

        # RPC calls run before any FOR UPDATE/write statement. This bounded
        # read-only snapshot holds no row locks; the caller commits/rolls back
        # the later writes as one unit.

        try:
            self.rpc.verify_asset()
            head_value = self.rpc.get_block_number()
            if (
                not isinstance(head_value, int)
                or isinstance(head_value, bool)
                or head_value < 0
            ):
                raise ScannerError("invalid_chain_head")
            head = head_value
            pinned_head_hash = self.rpc.get_block_hash(head)
            if not isinstance(pinned_head_hash, str) or not _HASH_RE.fullmatch(pinned_head_hash):
                raise ScannerError("invalid_chain_head_hash")

            block_cache: dict[int, tuple[str, datetime]] = {}
            updates: list[dict[str, Any]] = []
            for row in transfer_rows:
                transfer_id, intent_id, block_number, stored_hash, status, stored_ts = row
                if status == "reorged":
                    continue
                block_number = int(block_number)
                if block_number > head:
                    updates.append({
                        "id": int(transfer_id), "intent_id": str(intent_id),
                        "block_hash": str(stored_hash).lower(), "reorged": True,
                    })
                    continue

                block = block_cache.get(block_number)
                if block is None:
                    canonical_hash = self.rpc.get_block_hash(block_number)
                    timestamp_value = self.rpc.get_block_timestamp(block_number)
                    if (
                        not isinstance(canonical_hash, str)
                        or not _HASH_RE.fullmatch(canonical_hash)
                        or not isinstance(timestamp_value, int)
                        or isinstance(timestamp_value, bool)
                        or timestamp_value <= 0
                    ):
                        raise ScannerError("invalid_canonical_block_evidence")
                    block = (
                        canonical_hash.lower(),
                        datetime.fromtimestamp(timestamp_value, tz=timezone.utc),
                    )
                    block_cache[block_number] = block

                canonical_hash, block_timestamp = block
                if canonical_hash != str(stored_hash).lower():
                    updates.append({
                        "id": int(transfer_id), "intent_id": str(intent_id),
                        "block_hash": str(stored_hash).lower(), "reorged": True,
                    })
                    continue
                if stored_ts is not None and stored_ts != block_timestamp:
                    raise ScannerError("stored_block_timestamp_conflict")

                confirmations = max(0, head - block_number + 1)
                updates.append({
                    "id": int(transfer_id),
                    "intent_id": str(intent_id),
                    "block_hash": str(stored_hash).lower(),
                    "reorged": False,
                    "block_timestamp": block_timestamp,
                    "confirmations": confirmations,
                })

            final_head_hash = self.rpc.get_block_hash(head)
            if (
                not isinstance(final_head_hash, str)
                or not _HASH_RE.fullmatch(final_head_hash)
                or final_head_hash.lower() != pinned_head_hash.lower()
            ):
                raise ScannerError("chain_changed_during_confirmation")
        except ScannerError as exc:
            return {
                "status": "rpc_error",
                "reason": exc.code,
                "intents": 0,
                "transfers": 0,
            }
        except Exception:
            return {
                "status": "rpc_error",
                "reason": "confirmation_rpc_failed",
                "intents": 0,
                "transfers": 0,
            }

        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT id, expected_amount_atomic, required_confirmations,
                       expires_at, status
                FROM payment_intents
                WHERE id = ANY(%s::uuid[])
                ORDER BY id
                FOR UPDATE
                """,
                (intent_ids,),
            )
            locked_intents = {
                str(row[0]): {
                    "expected": int(row[1]),
                    "required": int(row[2]),
                    "expires_at": row[3],
                    "status": row[4],
                }
                for row in cur.fetchall()
            }
            if set(locked_intents) != set(intent_ids):
                raise RuntimeError("confirmation_intent_changed_during_rpc")

            for update_row in updates:
                if update_row["reorged"]:
                    cur.execute(
                        """
                        UPDATE payment_transfers
                        SET transfer_status='reorged', confirmations=0,
                            confirmed_at=NULL, reorged_at=COALESCE(reorged_at,now())
                        WHERE id=%s AND payment_intent_id=%s
                          AND block_hash=%s
                          AND transfer_status IN ('observed','confirming','confirmed')
                        """,
                        (
                            update_row["id"], update_row["intent_id"],
                            update_row["block_hash"],
                        ),
                    )
                else:
                    required = locked_intents[update_row["intent_id"]]["required"]
                    is_confirmed = update_row["confirmations"] >= required
                    cur.execute(
                        """
                        UPDATE payment_transfers
                        SET block_timestamp=COALESCE(block_timestamp,%s),
                            confirmations=%s,
                            transfer_status=%s,
                            confirmed_at=CASE WHEN %s THEN COALESCE(confirmed_at,now()) ELSE NULL END
                        WHERE id=%s AND payment_intent_id=%s
                          AND block_hash=%s
                          AND transfer_status IN ('observed','confirming','confirmed')
                          AND (block_timestamp IS NULL OR block_timestamp=%s)
                        """,
                        (
                            update_row["block_timestamp"],
                            update_row["confirmations"],
                            "confirmed" if is_confirmed else "confirming",
                            is_confirmed,
                            update_row["id"],
                            update_row["intent_id"],
                            update_row["block_hash"],
                            update_row["block_timestamp"],
                        ),
                    )
                if cur.rowcount != 1:
                    raise RuntimeError("confirmation_transfer_changed_during_rpc")

            for intent_id, intent in locked_intents.items():
                cur.execute(
                    """
                    SELECT
                        COALESCE(SUM(amount_atomic) FILTER (
                            WHERE transfer_status IN ('observed','confirming','confirmed')
                              AND block_timestamp IS NOT NULL
                        ),0),
                        COALESCE(MIN(confirmations) FILTER (
                            WHERE transfer_status IN ('observed','confirming','confirmed')
                              AND block_timestamp IS NOT NULL
                        ),0),
                        COUNT(*) FILTER (
                            WHERE transfer_status IN ('observed','confirming','confirmed')
                              AND block_timestamp IS NOT NULL
                        ),
                        COUNT(*) FILTER (WHERE transfer_status='reorged'),
                        COALESCE(BOOL_OR(block_timestamp > %s) FILTER (
                            WHERE transfer_status IN ('observed','confirming','confirmed')
                              AND block_timestamp IS NOT NULL
                        ),FALSE)
                    FROM payment_transfers
                    WHERE payment_intent_id=%s
                      AND transfer_status IN ('observed','confirming','confirmed','reorged')
                    """,
                    (intent["expires_at"], intent_id),
                )
                total, min_confirmations, active_count, reorged_count, late = cur.fetchone()
                total = int(total or 0)
                min_confirmations = int(min_confirmations or 0)
                current_status = intent["status"]

                if current_status in {"paid", "rejected", "overpaid_review"}:
                    continue
                if late:
                    next_status, reason = "overpaid_review", "late_payment"
                elif total > intent["expected"]:
                    next_status, reason = "overpaid_review", "overpayment"
                elif total == intent["expected"] and active_count:
                    # C4-C, not this worker, performs the atomic paid+grant transaction.
                    next_status, reason = "confirming", "exact_amount_waiting_for_settlement"
                elif 0 < total < intent["expected"]:
                    next_status, reason = "underpaid", "partial_payment_observed"
                elif total == 0 and reorged_count:
                    next_status, reason = "reorged", "all_observed_transfers_reorged"
                elif total == 0 and datetime.now(timezone.utc) >= intent["expires_at"]:
                    next_status, reason = "expired", "payment_intent_expired"
                else:
                    next_status, reason = "created", "awaiting_payment"

                if next_status != current_status:
                    cur.execute(
                        """
                        UPDATE payment_intents
                        SET received_amount_atomic=%s, current_confirmations=%s,
                            status=%s, updated_at=now()
                        WHERE id=%s
                        """,
                        (total, min_confirmations, next_status, intent_id),
                    )
                    cur.execute(
                        """
                        INSERT INTO payment_status_events (
                            payment_intent_id, old_status, new_status,
                            actor, reason, evidence
                        ) VALUES (%s,%s,%s,'system',%s,%s)
                        """,
                        (
                            intent_id, current_status, next_status, reason,
                            Json({
                                "worker": "bsc_confirmation",
                                "head": head,
                                "received_amount_atomic": str(total),
                                "current_confirmations": min_confirmations,
                                "active_transfer_count": int(active_count),
                                "reorged_transfer_count": int(reorged_count),
                                "late_payment": bool(late),
                            }),
                        ),
                    )
                else:
                    cur.execute(
                        """
                        UPDATE payment_intents
                        SET received_amount_atomic=%s, current_confirmations=%s,
                            updated_at=now()
                        WHERE id=%s
                        """,
                        (total, min_confirmations, intent_id),
                    )

        return {
            "status": "processed",
            "head": head,
            "intents": len(intent_ids),
            "transfers": len(updates),
        }
