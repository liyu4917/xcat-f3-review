"""Fail-closed 5C Gas/Sweep state transitions; no RPC, signing or broadcast."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Protocol
from uuid import UUID

from sqlalchemy import or_, select
from sqlalchemy.orm import Session

from ..payment_operation_models import PaymentGasJob, PaymentOperationEvent, PaymentSweepJob


class InvalidOperationTransition(ValueError):
    pass


class OperationNotFound(LookupError):
    pass


class OperationLeaseError(RuntimeError):
    pass


GAS_TRANSITIONS = {
    "queued": {"estimating", "failed", "manual_review"},
    "estimating": {"approved", "queued", "failed", "manual_review"},
    "approved": {"broadcasting", "failed", "manual_review"},
    "broadcasting": {"confirming", "manual_review", "failed"},
    "confirming": {"completed", "manual_review", "failed"},
    "failed": {"queued", "manual_review"}, "manual_review": set(), "completed": set(),
}
SWEEP_TRANSITIONS = {
    "queued": {"waiting_threshold", "gas_pending", "broadcasting", "failed", "manual_review"},
    "waiting_threshold": {"queued", "failed", "manual_review"},
    "gas_pending": {"broadcasting", "failed", "manual_review"},
    "broadcasting": {"confirming", "manual_review", "failed"},
    "confirming": {"completed", "manual_review", "failed"},
    "failed": {"queued", "manual_review"}, "manual_review": set(), "completed": set(),
}


@dataclass(frozen=True)
class TransactionIntent:
    operation_type: str
    operation_id: UUID
    chain_id: int
    sender: str
    recipient: str
    value_atomic: str
    nonce: int
    intent_version: int
    intent_hash: str
    call_type: str


class SignerClient(Protocol):
    """Interface only. Production signer implementation belongs to a later phase."""
    def sign_intent(self, intent: TransactionIntent) -> str: ...


class FakeSigner:
    """Returns a non-transaction test marker and enforces the C5 allow-list."""
    def sign_intent(self, intent: TransactionIntent) -> str:
        if intent.operation_type not in {"gas", "sweep"}:
            raise ValueError("unsupported_operation_type")
        if intent.chain_id != 56:
            raise ValueError("unsupported_chain")
        if intent.call_type not in {"native_gas_transfer", "erc20_transfer"}:
            raise ValueError("unsupported_call_type")
        expected = {"gas": "native_gas_transfer", "sweep": "erc20_transfer"}
        if intent.call_type != expected[intent.operation_type]:
            raise ValueError("operation_call_type_mismatch")
        if intent.nonce < 0 or intent.intent_version < 1:
            raise ValueError("invalid_intent_metadata")
        if len(intent.intent_hash) != 64 or any(c not in "0123456789abcdefABCDEF" for c in intent.intent_hash):
            raise ValueError("invalid_intent_hash")
        if not intent.value_atomic.isdigit() or int(intent.value_atomic) <= 0:
            raise ValueError("invalid_atomic_amount")
        for address in (intent.sender, intent.recipient):
            if len(address) != 42 or not address.startswith("0x") or any(c not in "0123456789abcdefABCDEF" for c in address[2:]):
                raise ValueError("invalid_address")
        return "FAKE-SIGNATURE:" + intent.intent_hash


def _transition(session: Session, job: Any, operation_type: str, target: str,
                actor: str, reason: str | None, evidence: dict | None, *,
                worker_id: str | None = None,
                lease_generation: int | None = None) -> Any:
    if not actor or len(actor) > 64:
        raise ValueError("actor must be non-empty and <=64 characters")
    transitions = GAS_TRANSITIONS if operation_type == "gas" else SWEEP_TRANSITIONS
    old = job.status
    if target not in transitions.get(old, set()):
        raise InvalidOperationTransition(f"{operation_type}: {old} -> {target} is not allowed")
    now = datetime.now(timezone.utc)
    if job.locked_by is None:
        # Only an operator may re-queue a failed job without an active worker lease.
        if not (old == "failed" and target == "queued"
                and worker_id is None and lease_generation is None):
            raise OperationLeaseError("operation_lease_required")
    else:
        if not worker_id or job.locked_by != worker_id:
            raise OperationLeaseError("operation_lease_owner_mismatch")
        if lease_generation is None or int(job.lease_generation) != lease_generation:
            raise OperationLeaseError("operation_lease_generation_mismatch")
        if job.locked_until is None or job.locked_until <= now:
            raise OperationLeaseError("operation_lease_expired")
    job.status = target
    job.updated_at = now
    # Keep the lease while a worker is actively progressing the operation.
    # Release it only when work is complete, failed, parked, or rescheduled.
    if target in {"queued", "waiting_threshold", "gas_pending", "failed", "manual_review", "completed"}:
        job.locked_by = None
        job.locked_until = None
    if target == "completed":
        job.completed_at = now
    session.add(PaymentOperationEvent(
        operation_type=operation_type, operation_id=job.id,
        old_status=old, new_status=target, actor=actor,
        reason=reason, evidence=evidence,
    ))
    return job


def transition_gas_job(session: Session, job_id: UUID, target: str, *,
                       actor: str, reason: str | None = None,
                       evidence: dict | None = None, worker_id: str | None = None,
                       lease_generation: int | None = None) -> PaymentGasJob:
    job = session.execute(
        select(PaymentGasJob).where(PaymentGasJob.id == job_id).with_for_update()
    ).scalar_one_or_none()
    if job is None:
        raise OperationNotFound(str(job_id))
    return _transition(session, job, "gas", target, actor, reason, evidence,
                       worker_id=worker_id, lease_generation=lease_generation)


def transition_sweep_job(session: Session, job_id: UUID, target: str, *,
                         actor: str, reason: str | None = None,
                         evidence: dict | None = None, worker_id: str | None = None,
                         lease_generation: int | None = None) -> PaymentSweepJob:
    job = session.execute(
        select(PaymentSweepJob).where(PaymentSweepJob.id == job_id).with_for_update()
    ).scalar_one_or_none()
    if job is None:
        raise OperationNotFound(str(job_id))
    return _transition(session, job, "sweep", target, actor, reason, evidence,
                       worker_id=worker_id, lease_generation=lease_generation)


def validate_intent_payload(payload: dict[str, Any]) -> None:
    """Validate a structured transfer intent; never accept opaque calldata or secrets."""
    forbidden = {
        "private_key", "privatekey", "seed", "mnemonic", "xprv",
        "signed_raw_transaction", "raw_transaction", "signature",
    }
    keys = {str(k).lower() for k in payload}
    if keys & forbidden:
        raise ValueError("secret_or_signed_transaction_field_forbidden")
    allowed = {
        "chain_id", "from", "to", "value_atomic", "nonce",
        "intent_version", "intent_hash", "call_type", "token_contract",
        "amount_atomic",
    }
    if not keys <= allowed:
        raise ValueError("unknown_transaction_intent_field")
    if payload.get("chain_id") != 56:
        raise ValueError("unsupported_chain")
    call_type = payload.get("call_type")
    if call_type not in {"native_gas_transfer", "erc20_transfer"}:
        raise ValueError("unsupported_call_type")
    if not isinstance(payload.get("nonce"), int) or payload["nonce"] < 0:
        raise ValueError("invalid_nonce")
    if "intent_hash" in payload:
        digest = str(payload["intent_hash"])
        if len(digest) != 64 or any(c not in "0123456789abcdefABCDEF" for c in digest):
            raise ValueError("invalid_intent_hash")
    if call_type == "native_gas_transfer":
        amount = payload.get("value_atomic")
        if amount is None:
            raise ValueError("native_transfer_value_required")
    else:
        token = str(payload.get("token_contract", ""))
        if len(token) != 42 or not token.startswith("0x") or any(c not in "0123456789abcdefABCDEF" for c in token[2:]):
            raise ValueError("invalid_token_contract")
        amount = payload.get("amount_atomic")
        if amount is None:
            raise ValueError("erc20_transfer_amount_required")
    if not str(amount).isdigit() or int(amount) <= 0:
        raise ValueError("invalid_atomic_amount")
    for field in ("from", "to"):
        if field in payload:
            address = str(payload[field])
            if len(address) != 42 or not address.startswith("0x") or any(c not in "0123456789abcdefABCDEF" for c in address[2:]):
                raise ValueError("invalid_address")



def _claim_due_job(session: Session, model: type, statuses: tuple[str, ...],
                   worker_id: str, lease_seconds: int) -> Any | None:
    """Claim one due job atomically; expired leases are reclaimable after crashes."""
    from datetime import timedelta

    if not worker_id or len(worker_id) > 128:
        raise ValueError("worker_id must be non-empty and <=128 characters")
    if not isinstance(lease_seconds, int) or lease_seconds < 5 or lease_seconds > 3600:
        raise ValueError("lease_seconds must be between 5 and 3600")
    now = datetime.now(timezone.utc)
    stmt = (
        select(model)
        .where(
            model.status.in_(statuses),
            or_(model.next_attempt_at.is_(None), model.next_attempt_at <= now),
            or_(model.locked_until.is_(None), model.locked_until <= now),
        )
        .order_by(model.created_at.asc(), model.id.asc())
        .limit(1)
        .with_for_update(skip_locked=True)
    )
    job = session.execute(stmt).scalar_one_or_none()
    if job is None:
        return None
    job.locked_by = worker_id
    job.locked_until = now + timedelta(seconds=lease_seconds)
    job.attempt_count += 1
    job.lease_generation = int(job.lease_generation or 0) + 1
    job.updated_at = now
    return job


def _renew_job_lease(session: Session, model: type, job_id: UUID,
                      worker_id: str, lease_generation: int,
                      lease_seconds: int) -> Any:
    from datetime import timedelta

    if not worker_id or len(worker_id) > 128:
        raise ValueError("worker_id must be non-empty and <=128 characters")
    if not isinstance(lease_seconds, int) or lease_seconds < 5 or lease_seconds > 3600:
        raise ValueError("lease_seconds must be between 5 and 3600")
    if not isinstance(lease_generation, int) or lease_generation < 1:
        raise ValueError("lease_generation must be a positive integer")
    job = session.execute(
        select(model).where(model.id == job_id).with_for_update()
    ).scalar_one_or_none()
    if job is None:
        raise OperationNotFound(str(job_id))
    now = datetime.now(timezone.utc)
    if job.locked_by != worker_id:
        raise OperationLeaseError("operation_lease_owner_mismatch")
    if int(job.lease_generation) != lease_generation:
        raise OperationLeaseError("operation_lease_generation_mismatch")
    if job.locked_until is None or job.locked_until <= now:
        raise OperationLeaseError("operation_lease_expired")
    job.locked_until = now + timedelta(seconds=lease_seconds)
    job.updated_at = now
    return job


def renew_gas_job_lease(session: Session, job_id: UUID, worker_id: str,
                        lease_generation: int, *, lease_seconds: int = 60) -> PaymentGasJob:
    return _renew_job_lease(session, PaymentGasJob, job_id, worker_id,
                            lease_generation, lease_seconds)


def renew_sweep_job_lease(session: Session, job_id: UUID, worker_id: str,
                          lease_generation: int, *, lease_seconds: int = 60) -> PaymentSweepJob:
    return _renew_job_lease(session, PaymentSweepJob, job_id, worker_id,
                            lease_generation, lease_seconds)


def claim_due_gas_job(session: Session, worker_id: str, *,
                      lease_seconds: int = 60) -> PaymentGasJob | None:
    return _claim_due_job(
        session, PaymentGasJob, ("queued", "estimating", "approved", "broadcasting", "confirming"), worker_id, lease_seconds
    )


def claim_due_sweep_job(session: Session, worker_id: str, *,
                        lease_seconds: int = 60) -> PaymentSweepJob | None:
    return _claim_due_job(
        session, PaymentSweepJob,
        ("queued", "waiting_threshold", "gas_pending", "broadcasting", "confirming"),
        worker_id, lease_seconds,
    )
