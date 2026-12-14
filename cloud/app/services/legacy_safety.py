"""Fail-closed service guards for legacy event, ledger and payout workflows.

The caller owns the transaction boundary. These functions lock the rows they
must serialize, but never commit independently from the caller's unit of work.
"""
from __future__ import annotations

import hashlib
import json
import re
from typing import Any
from uuid import UUID

from psycopg2.extras import Json


class GuardRejected(RuntimeError):
    """The requested operation violates a business safety guard."""


def _canonical_hash(value: dict[str, Any]) -> str:
    raw = json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def quarantine_sealed_late_event(
    conn,
    *,
    source_id: UUID | str,
    source_epoch: int,
    producer_seq: int,
    event_id: UUID | str,
    payload: dict[str, Any],
    payload_hash: str,
) -> str:
    """Store sealed late arrivals as immutable conflict evidence, never as signals."""
    if producer_seq <= 0 or not re.fullmatch(r"[0-9a-fA-F]{64}", payload_hash):
        raise ValueError("invalid producer_seq or payload_hash")
    conflict_key = _canonical_hash({
        "source_id": str(source_id),
        "source_epoch": int(source_epoch),
        "producer_seq": int(producer_seq),
        "event_id": str(event_id),
        "payload_hash": payload_hash.lower(),
    })
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT resolution_status
            FROM source_epoch_sequence_gaps
            WHERE source_id=%s AND source_epoch=%s AND producer_seq=%s
            FOR UPDATE
            """,
            (str(source_id), source_epoch, producer_seq),
        )
        row = cur.fetchone()
        if row is None or row[0] != "sealed":
            raise GuardRejected("event sequence is not sealed")
        cur.execute(
            """
            INSERT INTO source_event_conflicts (
                source_id, source_epoch, producer_seq, event_id, payload,
                payload_hash, conflict_type, conflict_key
            ) VALUES (%s,%s,%s,%s,%s,%s,'sealed_sequence_late_arrival',%s)
            ON CONFLICT (conflict_key) DO NOTHING
            """,
            (
                str(source_id), source_epoch, producer_seq, str(event_id),
                Json(payload), payload_hash.lower(), conflict_key,
            ),
        )
    return "rejected_seq_sealed"


def guard_cashflow_posting(conn, *, adjustment_id: int) -> str:
    """Route abnormal zero-share ledgers to manual review without issuing shares."""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT account_uid, status
            FROM performance_cashflow_adjustments
            WHERE id=%s
            FOR UPDATE
            """,
            (adjustment_id,),
        )
        adjustment = cur.fetchone()
        if adjustment is None:
            raise GuardRejected("cashflow adjustment not found")
        account_uid, status = adjustment
        if status != "ready":
            return status
        cur.execute(
            """
            SELECT total_shares, performance_equity, nav, ledger_initialized
            FROM account_performance_state
            WHERE account_uid=%s
            FOR UPDATE
            """,
            (account_uid,),
        )
        state = cur.fetchone()
        if state is None:
            reason = "performance_state_missing"
        else:
            total_shares, _performance_equity, nav, initialized = state
            if not initialized:
                return "bootstrap_required"
            if total_shares == 0 or nav <= 0:
                reason = "initialized_ledger_zero_shares_or_invalid_nav"
            else:
                return "eligible"
        cur.execute(
            """
            UPDATE performance_cashflow_adjustments
            SET status='manual_review',
                classification_evidence =
                    COALESCE(classification_evidence, '{}'::jsonb)
                    || %s::jsonb
            WHERE id=%s AND status='ready'
            """,
            (
                Json({
                    "guard_code": reason,
                    "guard": "CASH-06",
                    "auto_rebuild_forbidden": True,
                }),
                adjustment_id,
            ),
        )
    return "manual_review"


def retry_payout_with_evidence(
    conn,
    *,
    old_payout_id: int,
    new_batch_id: int,
    admin_id: UUID | str,
    chain_evidence: dict[str, Any],
    approval_reference: str,
    approved_at: str,
) -> int:
    """Create a linked retry only after final chain evidence and authorized approval."""
    required = {
        "verified_by", "verification_id", "original_tx_hash",
        "terminal_state", "block_height", "block_hash", "confirmations",
        "required_confirmations",
    }
    if not required.issubset(chain_evidence):
        raise GuardRejected("chain terminal evidence is incomplete")
    if chain_evidence.get("verified_by") != "chain_watcher":
        raise GuardRejected("chain evidence was not verified by chain watcher")
    if not chain_evidence.get("verification_id"):
        raise GuardRejected("chain verification id is required")
    try:
        block_height = int(chain_evidence["block_height"])
        confirmations = int(chain_evidence["confirmations"])
        required_confirmations = int(chain_evidence["required_confirmations"])
    except (TypeError, ValueError):
        raise GuardRejected("invalid chain confirmation evidence")
    if (
        block_height < 0
        or required_confirmations <= 0
        or confirmations < required_confirmations
        or not re.fullmatch(r"0x[0-9a-fA-F]{64}", str(chain_evidence["block_hash"]))
    ):
        raise GuardRejected("chain terminal evidence has insufficient finality")
    terminal = chain_evidence.get("terminal_state")
    if terminal == "reverted":
        if chain_evidence.get("receipt_status") != 0:
            raise GuardRejected("reverted proof requires receipt_status=0")
    elif terminal == "nonce_consumed":
        if (
            not chain_evidence.get("replacement_tx_hash")
            or chain_evidence.get("replacement_receipt_status") != 1
            or chain_evidence.get("same_sender_nonce_confirmed") is not True
        ):
            raise GuardRejected("nonce-consumed proof is incomplete")
    else:
        raise GuardRejected("original transaction is not proven terminal")
    if not approval_reference.strip() or not approved_at.strip():
        raise GuardRejected("authorized approval record is required")

    with conn.cursor() as cur:
        cur.execute(
            "SELECT role, status FROM admin_users WHERE id=%s FOR SHARE",
            (str(admin_id),),
        )
        admin = cur.fetchone()
        if admin is None or admin[0] not in {"super_admin", "finance"} or admin[1] != "active":
            raise GuardRejected("active finance/super_admin approval required")

        cur.execute(
            """
            SELECT provider_id, amount_usdt, network, address, tx_hash, status
            FROM payout_transactions
            WHERE id=%s
            FOR UPDATE
            """,
            (old_payout_id,),
        )
        old = cur.fetchone()
        if old is None:
            raise GuardRejected("original payout not found")
        provider_id, amount, network, address, old_tx_hash, old_status = old
        if old_status not in {"failed", "dropped"}:
            raise GuardRejected("only failed/dropped payout may be retried")
        if not old_tx_hash or chain_evidence["original_tx_hash"].lower() != old_tx_hash.lower():
            raise GuardRejected("terminal evidence does not match original tx hash")

        cur.execute(
            """
            SELECT 1 FROM payout_transactions
            WHERE retry_of_payout_transaction_id=%s
            LIMIT 1
            """,
            (old_payout_id,),
        )
        if cur.fetchone() is not None:
            raise GuardRejected("a retry already exists for this payout")

        cur.execute(
            "SELECT provider_id, network, status FROM payout_batches WHERE id=%s",
            (new_batch_id,),
        )
        batch = cur.fetchone()
        if batch is None or batch[0] != provider_id or batch[1] != network:
            raise GuardRejected("replacement batch provider/network mismatch")
        if batch[2] not in {"draft", "approved"}:
            raise GuardRejected("replacement batch is not accepting payouts")

        cur.execute(
            """
            INSERT INTO payout_transactions (
                provider_id, batch_id, amount_usdt, network, address,
                status, retry_of_payout_transaction_id, created_at, updated_at
            ) VALUES (%s,%s,%s,%s,%s,'in_batch',%s,now(),now())
            RETURNING id
            """,
            (provider_id, new_batch_id, amount, network, address, old_payout_id),
        )
        new_id = cur.fetchone()[0]
        cur.execute(
            """
            INSERT INTO payout_status_events (
                payout_transaction_id, old_status, new_status, actor, reason, evidence
            ) VALUES (%s,NULL,'in_batch',%s,'approved retry created',%s)
            """,
            (
                new_id,
                f"admin:{admin_id}",
                Json({
                    "original_payout_id": old_payout_id,
                    "chain_evidence": chain_evidence,
                    "approval_reference": approval_reference,
                    "approved_at": approved_at,
                }),
            ),
        )
    return new_id
