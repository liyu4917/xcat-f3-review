"""Detect paid-order Transfer reorgs and revoke only the affected entitlement.

This worker consumes scanner-persisted reorg evidence. It never refunds,
signs, broadcasts, funds Gas, or sweeps tokens. A deep-reorg pause blocks
automatic revocation until an explicit audited operator resolution exists.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from psycopg2.extras import Json

from .bsc_scanner import BSC_BSC_USD_CONTRACT, BSC_CHAIN_ID


class ReorgRecoveryIntegrityError(RuntimeError):
    def __init__(self, code: str):
        super().__init__(code)
        self.code = code


@dataclass(frozen=True)
class ReorgRecoveryConfig:
    batch_size: int = 50

    def __post_init__(self):
        if isinstance(self.batch_size, bool) or not 1 <= self.batch_size <= 500:
            raise ValueError("reorg recovery batch_size must be between 1 and 500")


class BscPaidOrderReorgRecovery:
    """Process a bounded batch; caller owns commit/rollback."""

    def __init__(self, config: ReorgRecoveryConfig | None = None):
        self.config = config or ReorgRecoveryConfig()

    def run_once(self, conn) -> dict[str, Any]:
        scanner_lock_key = (
            f"xcat:bsc-scanner:{BSC_CHAIN_ID}:{BSC_BSC_USD_CONTRACT.lower()}"
        )
        confirmation_lock_key = (
            f"xcat:bsc-confirmation:{BSC_CHAIN_ID}:{BSC_BSC_USD_CONTRACT.lower()}"
        )
        recovery_lock_key = (
            f"xcat:bsc-reorg-recovery:{BSC_CHAIN_ID}:{BSC_BSC_USD_CONTRACT.lower()}"
        )
        with conn.cursor() as cur:
            for key, busy_status in (
                (scanner_lock_key, "scanner_busy"),
                (confirmation_lock_key, "confirmation_busy"),
                (recovery_lock_key, "locked"),
            ):
                cur.execute(
                    "SELECT pg_try_advisory_xact_lock(hashtextextended(%s, 0))",
                    (key,),
                )
                if not bool(cur.fetchone()[0]):
                    return {
                        "status": busy_status,
                        "revoked": 0,
                        "checked": 0,
                        "manual_review": [],
                    }

            cur.execute(
                """
                SELECT EXISTS (
                    SELECT 1
                    FROM payment_scan_events pause
                    WHERE pause.chain_id=%s
                      AND lower(pause.token_contract)=lower(%s)
                      AND pause.event_type='deep_reorg_pause'
                      AND pause.id = (
                          SELECT max(latest.id)
                          FROM payment_scan_events latest
                          WHERE latest.chain_id=pause.chain_id
                            AND lower(latest.token_contract)=lower(pause.token_contract)
                            AND latest.event_type='deep_reorg_pause'
                      )
                      AND NOT EXISTS (
                          SELECT 1
                          FROM payment_scan_resolutions resolution
                          JOIN admin_actions action
                            ON action.id=resolution.admin_action_id
                           AND action.admin_id=resolution.admin_user_id
                           AND action.action_type='deep_reorg_resolved'
                           AND action.target_type='payment_scan_resolution'
                           AND action.target_id=resolution.id
                          JOIN payment_scan_events resolved
                            ON resolved.event_type='deep_reorg_resolved'
                           AND resolved.chain_id=pause.chain_id
                           AND lower(resolved.token_contract)=lower(pause.token_contract)
                           AND resolved.id > pause.id
                           AND resolved.details->>'resolution_id'=resolution.id::text
                           AND resolved.details->>'admin_action_id'=action.id::text
                           AND resolved.details->>'admin_user_id'=resolution.admin_user_id::text
                          WHERE resolution.pause_event_id=pause.id
                            AND resolution.admin_role='super_admin'
                            AND action.payload->>'pause_event_id'=pause.id::text
                            AND action.payload->>'resolution_id'=resolution.id::text
                      )
                )
                """,
                (BSC_CHAIN_ID, BSC_BSC_USD_CONTRACT),
            )
            if cur.fetchone()[0]:
                return {
                    "status": "deep_reorg_pause",
                    "revoked": 0,
                    "checked": 0,
                    "manual_review": [],
                }

            cur.execute(
                """
                SELECT pi.id, pi.order_id, pi.user_id, pi.receive_address, paid_event.evidence
                FROM payment_intents pi
                JOIN orders o ON o.id=pi.order_id AND o.user_id=pi.user_id
                JOIN LATERAL (
                    SELECT evidence
                    FROM payment_status_events
                    WHERE payment_intent_id=pi.id
                      AND reason='confirmed_payment_settled'
                      AND new_status='paid'
                    ORDER BY id DESC
                    LIMIT 1
                ) paid_event ON TRUE
                WHERE pi.chain_id=%s AND lower(pi.token_contract)=lower(%s)
                  AND pi.status='paid' AND o.status='paid'
                  AND (
                    jsonb_typeof(paid_event.evidence->'transfers') IS DISTINCT FROM 'array'
                    OR CASE
                         WHEN jsonb_typeof(paid_event.evidence->'transfers')='array'
                         THEN jsonb_array_length(paid_event.evidence->'transfers')=0
                         ELSE TRUE
                       END
                    OR EXISTS (
                        SELECT 1
                        FROM jsonb_array_elements(
                            CASE
                              WHEN jsonb_typeof(paid_event.evidence->'transfers')='array'
                              THEN paid_event.evidence->'transfers'
                              ELSE '[]'::jsonb
                            END
                        ) AS settled(item)
                        LEFT JOIN payment_transfers t
                          ON t.payment_intent_id=pi.id
                         AND t.chain_id=pi.chain_id
                         AND t.tx_hash=settled.item->>'tx_hash'
                         AND t.log_index=(settled.item->>'log_index')::integer
                        WHERE t.id IS NULL
                           OR t.chain_id<>pi.chain_id
                           OR lower(t.token_contract)<>lower(pi.token_contract)
                           OR lower(t.to_address)<>lower(pi.receive_address)
                           OR t.receipt_status<>1
                           OR t.amount_atomic<>(settled.item->>'amount_atomic')::numeric
                           OR (
                              t.block_number=(settled.item->>'block_number')::bigint
                              AND lower(t.block_hash)=lower(settled.item->>'block_hash')
                              AND (
                                t.block_timestamp IS NULL
                                OR t.block_timestamp<>(settled.item->>'block_timestamp')::timestamptz
                              )
                           )
                           OR (
                              (
                                t.transfer_status='reorged'
                                OR t.block_number<>(settled.item->>'block_number')::bigint
                                OR lower(t.block_hash)<>lower(settled.item->>'block_hash')
                              )
                              AND NOT (
                                t.transfer_status='confirmed'
                                AND t.confirmations>=pi.required_confirmations
                                AND t.block_timestamp IS NOT NULL
                                AND t.block_timestamp<=pi.expires_at
                              )
                              AND (
                                pi.scan_through_block IS NOT NULL
                                AND pi.scan_through_block>=t.block_number
                              )
                           )
                    )
                  )
                ORDER BY pi.updated_at, pi.id
                LIMIT %s
                FOR UPDATE OF pi,o SKIP LOCKED
                """,
                (BSC_CHAIN_ID, BSC_BSC_USD_CONTRACT, self.config.batch_size),
            )
            candidates = cur.fetchall()
            if not candidates:
                return {
                    "status": "no_work",
                    "revoked": 0,
                    "checked": 0,
                    "manual_review": [],
                }

            revoked = 0
            checked = 0
            manual_review: list[dict[str, str]] = []
            for intent_id, order_id, user_id, receive_address, evidence in candidates:
                checked += 1
                cur.execute("SAVEPOINT paid_reorg_item")
                try:
                    result = self._recover_one(
                        cur,
                        intent_id=str(intent_id),
                        order_id=str(order_id),
                        user_id=str(user_id),
                        receive_address=str(receive_address),
                        evidence=evidence,
                    )
                except ReorgRecoveryIntegrityError as exc:
                    cur.execute("ROLLBACK TO SAVEPOINT paid_reorg_item")
                    cur.execute("RELEASE SAVEPOINT paid_reorg_item")
                    self._record_manual_review(cur, str(intent_id), exc.code)
                    manual_review.append({
                        "intent_id": str(intent_id),
                        "reason": exc.code,
                    })
                    continue
                cur.execute("RELEASE SAVEPOINT paid_reorg_item")
                if result == "revoked":
                    revoked += 1

        return {
            "status": "processed",
            "revoked": revoked,
            "checked": checked,
            "manual_review": manual_review,
        }

    def _record_manual_review(self, cur, intent_id: str, reason_code: str) -> None:
        cur.execute("SELECT status FROM payment_intents WHERE id=%s", (intent_id,))
        row = cur.fetchone()
        if row is None:
            return
        cur.execute(
            """
            SELECT 1 FROM payment_status_events
            WHERE payment_intent_id=%s
              AND reason='manual_review_required'
              AND evidence->>'worker'='bsc_paid_reorg_recovery'
              AND evidence->>'reason_code'=%s
            LIMIT 1
            """,
            (intent_id, reason_code),
        )
        if cur.fetchone() is not None:
            return
        cur.execute(
            """
            INSERT INTO payment_status_events (
                payment_intent_id,old_status,new_status,actor,reason,evidence
            ) VALUES (%s,%s,%s,'system','manual_review_required',%s)
            """,
            (
                intent_id, row[0], row[0],
                Json({
                    "worker": "bsc_paid_reorg_recovery",
                    "reason_code": reason_code,
                }),
            ),
        )

    def _recover_one(
        self,
        cur,
        *,
        intent_id: str,
        order_id: str,
        user_id: str,
        receive_address: str,
        evidence: Any,
    ) -> str:
        if not isinstance(evidence, dict) or not isinstance(evidence.get("transfers"), list):
            raise ReorgRecoveryIntegrityError("settlement_transfer_evidence_missing")
        settled_transfers = evidence["transfers"]
        if not settled_transfers:
            raise ReorgRecoveryIntegrityError("settlement_transfer_evidence_empty")

        cur.execute(
            "SELECT scan_through_block FROM payment_intents WHERE id=%s",
            (intent_id,),
        )
        scan_through_block = cur.fetchone()[0]

        mismatches: list[dict[str, Any]] = []
        for item in settled_transfers:
            if not isinstance(item, dict):
                raise ReorgRecoveryIntegrityError("settlement_transfer_evidence_invalid")
            tx_hash = item.get("tx_hash")
            log_index = item.get("log_index")
            block_number = item.get("block_number")
            block_hash = item.get("block_hash")
            if (
                not isinstance(tx_hash, str)
                or not isinstance(log_index, int)
                or isinstance(log_index, bool)
                or not isinstance(block_number, int)
                or isinstance(block_number, bool)
                or not isinstance(block_hash, str)
            ):
                raise ReorgRecoveryIntegrityError("settlement_transfer_evidence_invalid")

            cur.execute(
                """
                SELECT id,payment_intent_id,block_number,block_hash,transfer_status,
                   chain_id,token_contract,to_address,amount_atomic,receipt_status,
                   confirmations,block_timestamp
                FROM payment_transfers
                WHERE chain_id=%s AND tx_hash=%s AND log_index=%s
                """,
                (BSC_CHAIN_ID, tx_hash, log_index),
            )
            transfer = cur.fetchone()
            if transfer is None:
                raise ReorgRecoveryIntegrityError("settled_transfer_record_missing")
            if str(transfer[1]) != intent_id:
                raise ReorgRecoveryIntegrityError("settled_transfer_intent_mismatch")
            # Scanner must have completed a rescan through the current
            # canonical transfer block before any paid entitlement is revoked.
            if (
                scan_through_block is None
                or int(scan_through_block) < int(transfer[2])
            ):
                return "pending"

            saved_amount = item.get("amount_atomic")
            if (
                int(transfer[5]) != BSC_CHAIN_ID
                or str(transfer[6]).lower() != BSC_BSC_USD_CONTRACT.lower()
                or str(transfer[7]).lower() != receive_address.lower()
                or int(transfer[9]) != 1
                or saved_amount is None
                or int(transfer[8]) != int(saved_amount)
            ):
                raise ReorgRecoveryIntegrityError("settled_transfer_identity_mismatch")

            status_reorged = transfer[4] == "reorged"
            block_changed = (
                int(transfer[2]) != block_number
                or str(transfer[3]).lower() != block_hash.lower()
            )
            saved_timestamp = item.get("block_timestamp")
            if not block_changed and (
                saved_timestamp is None
                or transfer[11] is None
                or transfer[11].isoformat() != saved_timestamp
            ):
                raise ReorgRecoveryIntegrityError("settled_transfer_timestamp_mismatch")
            if block_changed and not status_reorged:
                cur.execute(
                    "SELECT required_confirmations,expires_at FROM payment_intents WHERE id=%s",
                    (intent_id,),
                )
                required_confirmations, expires_at = cur.fetchone()
                if transfer[4] in {"observed", "confirming"}:
                    return "pending"
                if transfer[4] == "confirmed":
                    if (
                        int(transfer[10]) < int(required_confirmations)
                        or transfer[11] is None
                    ):
                        return "pending"
                    if transfer[11] <= expires_at:
                        # The same tx/log was re-included in the canonical chain
                        # and C4-B has revalidated its confirmations. Preserve
                        # the already-granted entitlement; never re-grant it.
                        continue
            if status_reorged or block_changed:
                mismatches.append({
                    "transfer_id": int(transfer[0]),
                    "tx_hash": tx_hash,
                    "log_index": log_index,
                    "settled_block_number": block_number,
                    "settled_block_hash": block_hash,
                    "current_block_number": int(transfer[2]),
                    "current_block_hash": transfer[3],
                    "current_transfer_status": transfer[4],
                    "reorged_status": status_reorged,
                    "block_identity_changed": block_changed,
                })

        if not mismatches:
            return "unchanged"

        cur.execute("SELECT id FROM users WHERE id=%s FOR UPDATE", (user_id,))
        if cur.fetchone() is None:
            raise ReorgRecoveryIntegrityError("paid_order_user_missing")

        cur.execute(
            """
            SELECT id,status
            FROM subscriptions
            WHERE source_order_id=%s AND user_id=%s
            FOR UPDATE
            """,
            (order_id, user_id),
        )
        subscription = cur.fetchone()
        if subscription is None:
            raise ReorgRecoveryIntegrityError("paid_order_subscription_missing")

        cur.execute(
            """
            UPDATE payment_intents
            SET status='reorged', updated_at=now()
            WHERE id=%s AND status='paid'
            """,
            (intent_id,),
        )
        if cur.rowcount != 1:
            raise RuntimeError("payment_intent_reorg_recovery_race")

        cur.execute(
            """
            UPDATE orders
            SET status='payment_revoked'
            WHERE id=%s AND user_id=%s AND status='paid'
            """,
            (order_id, user_id),
        )
        if cur.rowcount != 1:
            raise RuntimeError("order_reorg_recovery_race")

        cur.execute(
            """
            UPDATE subscriptions
            SET status='cancelled'
            WHERE source_order_id=%s AND user_id=%s AND status <> 'cancelled'
            """,
            (order_id, user_id),
        )
        if cur.rowcount != 1 and subscription[1] != "cancelled":
            raise RuntimeError("subscription_reorg_recovery_race")

        cur.execute(
            """
            INSERT INTO payment_status_events (
                payment_intent_id,old_status,new_status,actor,reason,evidence
            ) VALUES (%s,'paid','reorged','system','paid_transfer_reorged',%s)
            """,
            (
                intent_id,
                Json({
                    "worker": "bsc_paid_reorg_recovery",
                    "order_id": order_id,
                    "subscription_id": str(subscription[0]),
                    "reorged_settlement_transfers": mismatches,
                    "settlement_evidence": evidence,
                    "order_status_after": "payment_revoked",
                    "subscription_status_after": "cancelled",
                    "refund_created": False,
                }),
            ),
        )
        return "revoked"


# Backward-compatible import name retained for the C4-C integration test suite.
BscPaidReorgRecoveryProcessor = BscPaidOrderReorgRecovery
