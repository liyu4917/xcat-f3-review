"""Atomic BSC payment settlement and membership entitlement grant.

This service consumes C4-B's persisted canonical Transfer evidence. It performs
no RPC calls, signing, broadcasting, Gas funding, or token sweeping.
"""
from __future__ import annotations

import hashlib
import hmac
import json
import re
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from typing import Any

from psycopg2.extras import Json

from .bsc_scanner import BSC_BSC_USD_CONTRACT, BSC_CHAIN_ID


_HASH_RE = re.compile(r"^[a-f0-9]{64}$")
ATOMIC_UNITS = Decimal(10) ** 18


class SettlementIntegrityError(RuntimeError):
    def __init__(self, code: str):
        super().__init__(code)
        self.code = code


@dataclass(frozen=True)
class SettlementConfig:
    batch_size: int = 25

    def __post_init__(self):
        if isinstance(self.batch_size, bool) or not 1 <= self.batch_size <= 250:
            raise ValueError("settlement batch_size must be between 1 and 250")


def _validate_plan_snapshot(
    snapshot: Any,
    snapshot_hash: Any,
    *,
    order_plan_id: Any,
    order_price: Any,
) -> int:
    if not isinstance(snapshot, dict) or not isinstance(snapshot_hash, str):
        raise SettlementIntegrityError("plan_snapshot_missing")
    if not _HASH_RE.fullmatch(snapshot_hash):
        raise SettlementIntegrityError("plan_snapshot_hash_invalid")

    canonical = json.dumps(
        snapshot, ensure_ascii=False, sort_keys=True, separators=(",", ":")
    )
    actual_hash = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
    if not hmac.compare_digest(actual_hash, snapshot_hash):
        raise SettlementIntegrityError("plan_snapshot_hash_mismatch")

    required = {
        "snapshot_schema_version",
        "plan_id",
        "plan_code",
        "plan_name",
        "price_usdt",
        "duration_days",
        "quota_accounts",
        "quota_sources",
        "quota_devices",
        "snapshot_created_at",
    }
    if not required.issubset(snapshot):
        raise SettlementIntegrityError("plan_snapshot_fields_missing")
    schema_version = snapshot.get("snapshot_schema_version")
    if (
        isinstance(schema_version, bool)
        or not isinstance(schema_version, int)
        or schema_version != 1
    ):
        raise SettlementIntegrityError("plan_snapshot_version_unsupported")
    if (
        isinstance(snapshot.get("plan_id"), bool)
        or not isinstance(snapshot.get("plan_id"), int)
        or snapshot["plan_id"] != int(order_plan_id)
    ):
        raise SettlementIntegrityError("plan_snapshot_plan_mismatch")

    duration_days = snapshot.get("duration_days")
    if (
        isinstance(duration_days, bool)
        or not isinstance(duration_days, int)
        or duration_days <= 0
    ):
        raise SettlementIntegrityError("plan_snapshot_duration_invalid")

    try:
        snapshot_price = Decimal(str(snapshot["price_usdt"]))
        order_price_decimal = Decimal(order_price)
    except (InvalidOperation, TypeError, ValueError):
        raise SettlementIntegrityError("plan_snapshot_price_invalid") from None
    if (
        not snapshot_price.is_finite()
        or not order_price_decimal.is_finite()
        or snapshot_price != order_price_decimal
    ):
        raise SettlementIntegrityError("plan_snapshot_price_mismatch")

    for field in ("plan_code", "plan_name", "snapshot_created_at"):
        if not isinstance(snapshot.get(field), str) or not snapshot[field].strip():
            raise SettlementIntegrityError(f"plan_snapshot_{field}_invalid")
    for field in ("quota_accounts", "quota_sources", "quota_devices"):
        value = snapshot.get(field)
        if isinstance(value, bool) or not isinstance(value, int) or value < 0:
            raise SettlementIntegrityError(f"plan_snapshot_{field}_invalid")
    return duration_days


class BscPaymentSettlementProcessor:
    """Settle a bounded batch; caller owns commit/rollback."""

    def __init__(self, config: SettlementConfig | None = None):
        self.config = config or SettlementConfig()

    def run_once(self, conn) -> dict[str, Any]:
        lock_key = f"xcat:bsc-settlement:{BSC_CHAIN_ID}:{BSC_BSC_USD_CONTRACT.lower()}"
        scanner_lock_key = (
            f"xcat:bsc-scanner:{BSC_CHAIN_ID}:"
            f"{BSC_BSC_USD_CONTRACT.lower()}"
        )
        confirmation_lock_key = (
            f"xcat:bsc-confirmation:{BSC_CHAIN_ID}:"
            f"{BSC_BSC_USD_CONTRACT.lower()}"
        )
        with conn.cursor() as cur:
            # Serialize against scanner range persistence and reorg rewinds.
            # The scanner uses the same transaction-level advisory lock.
            cur.execute(
                "SELECT pg_try_advisory_xact_lock(hashtextextended(%s, 0))",
                (scanner_lock_key,),
            )
            if not bool(cur.fetchone()[0]):
                return {"status": "scanner_busy", "settled": 0, "skipped": 0}
            # C4-B's confirmation worker uses a session advisory lock with the
            # same key. Do not settle while it is refreshing canonical evidence.
            cur.execute(
                "SELECT pg_try_advisory_xact_lock(hashtextextended(%s, 0))",
                (confirmation_lock_key,),
            )
            if not bool(cur.fetchone()[0]):
                return {"status": "confirmation_busy", "settled": 0, "skipped": 0}
            cur.execute(
                "SELECT pg_try_advisory_xact_lock(hashtextextended(%s, 0))",
                (lock_key,),
            )
            if not bool(cur.fetchone()[0]):
                return {"status": "locked", "settled": 0, "skipped": 0}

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
                return {"status": "deep_reorg_pause", "settled": 0, "skipped": 0}

            cur.execute(
                """
                SELECT id
                FROM payment_intents
                WHERE chain_id=%s AND token_contract=%s
                  AND status='confirming'
                  AND received_amount_atomic=expected_amount_atomic
                  AND scan_through_block IS NOT NULL
                ORDER BY updated_at, id
                LIMIT %s
                FOR UPDATE SKIP LOCKED
                """,
                (
                    BSC_CHAIN_ID,
                    BSC_BSC_USD_CONTRACT,
                    self.config.batch_size,
                ),
            )
            intent_ids = [str(row[0]) for row in cur.fetchall()]
            if not intent_ids:
                return {"status": "no_work", "settled": 0, "skipped": 0}

            settled = 0
            skipped = 0
            manual_review: list[dict[str, str]] = []
            for intent_id in intent_ids:
                cur.execute("SAVEPOINT payment_settlement_item")
                try:
                    result = self._settle_one(cur, intent_id)
                except SettlementIntegrityError as exc:
                    cur.execute("ROLLBACK TO SAVEPOINT payment_settlement_item")
                    cur.execute("RELEASE SAVEPOINT payment_settlement_item")
                    # Persist the integrity exception as an append-only audit event.
                    cur.execute(
                        """
                        SELECT status FROM payment_intents WHERE id=%s
                        """,
                        (intent_id,),
                    )
                    current = cur.fetchone()
                    if current is not None:
                        cur.execute(
                            """
                            SELECT 1 FROM payment_status_events
                            WHERE payment_intent_id=%s
                              AND reason='manual_review_required'
                              AND evidence->>'reason_code'=%s
                            LIMIT 1
                            """,
                            (intent_id, exc.code),
                        )
                        already_recorded = cur.fetchone() is not None
                        if not already_recorded:
                            cur.execute(
                                """
                                INSERT INTO payment_status_events (
                                    payment_intent_id,old_status,new_status,actor,reason,evidence
                                ) VALUES (%s,%s,%s,'system','manual_review_required',%s)
                                """,
                                (
                                    intent_id, current[0], current[0],
                                    Json({
                                        "worker": "bsc_payment_settlement",
                                        "reason_code": exc.code,
                                    }),
                                ),
                            )
                    manual_review.append({"intent_id": intent_id, "reason": exc.code})
                    skipped += 1
                    continue
                cur.execute("RELEASE SAVEPOINT payment_settlement_item")
                if result == "settled":
                    settled += 1
                else:
                    skipped += 1

        return {
            "status": "processed",
            "settled": settled,
            "skipped": skipped,
            "manual_review": manual_review,
        }

    def _settle_one(self, cur, intent_id: str) -> str:
        cur.execute(
            """
            SELECT
                pi.id, pi.order_id, pi.user_id, pi.chain_id, pi.token_contract,
                pi.token_decimals, pi.receive_address, pi.expected_amount_atomic,
                pi.received_amount_atomic, pi.required_confirmations,
                pi.current_confirmations, pi.expires_at, pi.status,
                pi.scan_through_block,
                o.id, o.user_id, o.order_type, o.plan_id, o.price_usdt,
                o.status, o.plan_snapshot, o.plan_snapshot_hash
            FROM payment_intents pi
            JOIN orders o ON o.id=pi.order_id AND o.user_id=pi.user_id
            WHERE pi.id=%s
            FOR UPDATE OF pi,o
            """,
            (intent_id,),
        )
        row = cur.fetchone()
        if row is None:
            raise SettlementIntegrityError("payment_order_link_missing")

        (
            _pi_id, order_id, user_id, chain_id, token_contract, token_decimals,
            receive_address, expected_atomic, received_atomic, required_conf,
            current_conf, expires_at, intent_status, scan_through_block,
            order_id2, order_user_id, order_type, plan_id, order_price,
            order_status, snapshot, snapshot_hash,
        ) = row

        if intent_status != "confirming":
            return "not_ready"
        if order_id != order_id2 or user_id != order_user_id:
            raise SettlementIntegrityError("payment_order_owner_mismatch")
        if order_status != "pending" or order_type != "plan" or plan_id is None:
            raise SettlementIntegrityError("order_not_payable")
        if (
            int(chain_id) != BSC_CHAIN_ID
            or str(token_contract).lower() != BSC_BSC_USD_CONTRACT.lower()
            or int(token_decimals) != 18
        ):
            raise SettlementIntegrityError("payment_asset_mismatch")

        expected = Decimal(order_price) * ATOMIC_UNITS
        if expected != expected.to_integral_value():
            raise SettlementIntegrityError("order_amount_not_atomic")
        if int(expected_atomic) != int(expected) or int(received_atomic) != int(expected):
            return "not_ready"

        duration_days = _validate_plan_snapshot(
            snapshot,
            snapshot_hash,
            order_plan_id=plan_id,
            order_price=order_price,
        )

        cur.execute(
            """
            SELECT id,tx_hash,log_index,amount_atomic,block_number,block_hash,
                   receipt_status,transfer_status,confirmations,block_timestamp,
                   chain_id,token_contract,to_address
            FROM payment_transfers
            WHERE payment_intent_id=%s
              AND transfer_status IN ('observed','confirming','confirmed')
            ORDER BY block_number,tx_hash,log_index
            FOR UPDATE
            """,
            (intent_id,),
        )
        transfer_rows = cur.fetchall()
        active_count = len(transfer_rows)
        transfer_total = sum(int(t[3]) for t in transfer_rows)
        valid_rows = [
            t for t in transfer_rows
            if t[7] == "confirmed"
            and int(t[8]) >= int(required_conf)
            and t[9] is not None
            and t[9] <= expires_at
            and int(t[6]) == 1
            and int(t[10]) == BSC_CHAIN_ID
            and str(t[11]).lower() == BSC_BSC_USD_CONTRACT.lower()
            and str(t[12]).lower() == str(receive_address).lower()
        ]
        valid_count = len(valid_rows)
        max_transfer_block = max((int(t[4]) for t in transfer_rows), default=None)
        if (
            active_count == 0
            or valid_count != active_count
            or max_transfer_block is None
            or scan_through_block is None
            or int(scan_through_block) < max_transfer_block
        ):
            return "not_ready"
        if transfer_total != int(expected):
            return "not_ready"
        current_conf = min(int(t[8]) for t in valid_rows)

        # Serialize subscription extension for the same member, even when two
        # different orders are being settled concurrently.
        cur.execute("SELECT id FROM users WHERE id=%s FOR UPDATE", (user_id,))
        if cur.fetchone() is None:
            raise SettlementIntegrityError("order_user_missing")

        cur.execute(
            "SELECT id FROM subscriptions WHERE source_order_id=%s FOR UPDATE",
            (order_id,),
        )
        if cur.fetchone() is not None:
            raise SettlementIntegrityError("subscription_source_order_already_exists")

        now = datetime.now(timezone.utc)
        cur.execute(
            """
            SELECT expires_at
            FROM subscriptions
            WHERE user_id=%s AND status='active' AND expires_at > %s
            ORDER BY expires_at DESC, id DESC
            FOR UPDATE
            """,
            (user_id, now),
        )
        active_expiries = [row[0] for row in cur.fetchall()]
        latest_expiry = active_expiries[0] if active_expiries else None
        starts_at = max(now, latest_expiry) if latest_expiry is not None else now
        expires_at_new = starts_at + timedelta(days=duration_days)
        subscription_id = str(uuid.uuid4())

        cur.execute(
            """
            INSERT INTO subscriptions (
                id,user_id,plan_id,source_order_id,status,starts_at,expires_at
            ) VALUES (%s,%s,%s,%s,'active',%s,%s)
            """,
            (
                subscription_id, str(user_id), int(plan_id), str(order_id),
                starts_at, expires_at_new,
            ),
        )
        cur.execute(
            """
            UPDATE payment_intents
            SET status='paid', confirmed_at=COALESCE(confirmed_at,now()),
                received_amount_atomic=%s, current_confirmations=%s,
                updated_at=now()
            WHERE id=%s AND status='confirming'
            """,
            (int(expected), int(current_conf), intent_id),
        )
        if cur.rowcount != 1:
            raise RuntimeError("payment_intent_changed_during_settlement")

        cur.execute(
            """
            UPDATE orders
            SET status='paid', paid_at=COALESCE(paid_at,now())
            WHERE id=%s AND user_id=%s AND status='pending'
            """,
            (str(order_id), str(user_id)),
        )
        if cur.rowcount != 1:
            raise RuntimeError("order_changed_during_settlement")

        cur.execute(
            """
            INSERT INTO payment_status_events (
                payment_intent_id,old_status,new_status,actor,reason,evidence
            ) VALUES (%s,'confirming','paid','system','confirmed_payment_settled',%s)
            """,
            (
                intent_id,
                Json({
                    "worker": "bsc_payment_settlement",
                    "order_id": str(order_id),
                    "subscription_id": subscription_id,
                    "transfer_count": active_count,
                    "transfers": [
                        {
                            "tx_hash": t[1],
                            "log_index": int(t[2]),
                            "block_number": int(t[4]),
                            "block_hash": t[5],
                            "amount_atomic": str(int(t[3])),
                            "confirmations": int(t[8]),
                            "block_timestamp": t[9].isoformat(),
                        }
                        for t in valid_rows
                    ],
                    "received_amount_atomic": str(int(expected)),
                    "required_confirmations": int(required_conf),
                    "current_confirmations": int(current_conf),
                    "plan_snapshot_hash": snapshot_hash,
                    "duration_days": duration_days,
                    "starts_at": starts_at.isoformat(),
                    "expires_at": expires_at_new.isoformat(),
                }),
            ),
        )
        return "settled"
