"""SQLAlchemy mappings for the 5C Gas and USDT sweep operation tables.

These tables contain transaction intent and chain evidence only. Signed raw
transactions, private keys, seed material, and signer credentials are forbidden.
"""
from __future__ import annotations

import uuid
from datetime import datetime
from decimal import Decimal
from typing import Any

from sqlalchemy import (
    BigInteger, CHAR, CheckConstraint, DateTime, ForeignKey, Index, Integer, SmallInteger,
    Numeric, String, Text, Uuid, func, text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from .db_base import Base


class PaymentGasJob(Base):
    __tablename__ = "payment_gas_jobs"
    __table_args__ = (
        CheckConstraint("chain_id > 0", name="ck_payment_gas_jobs_chain_id"),
        CheckConstraint("amount_wei > 0", name="ck_payment_gas_jobs_amount"),
        CheckConstraint("attempt_count >= 0", name="ck_payment_gas_jobs_attempt_count"),
        CheckConstraint("nonce IS NULL OR nonce >= 0", name="ck_payment_gas_jobs_nonce"),
        CheckConstraint("intent_version > 0", name="ck_payment_gas_jobs_intent_version"),
        CheckConstraint("lease_generation >= 0", name="ck_payment_gas_jobs_lease_generation"),
        CheckConstraint("tx_hash IS NULL OR tx_hash ~ '^0x[a-fA-F0-9]{64}$'", name="ck_payment_gas_jobs_tx_hash"),
        CheckConstraint("sender_address IS NULL OR sender_address ~ '^0x[a-fA-F0-9]{40}$'", name="ck_payment_gas_jobs_sender"),
        CheckConstraint("receive_address ~ '^0x[a-fA-F0-9]{40}$'", name="ck_payment_gas_jobs_receiver"),
        CheckConstraint("confirmed_block_hash IS NULL OR confirmed_block_hash ~ '^0x[a-fA-F0-9]{64}$'", name="ck_payment_gas_jobs_confirmed_hash"),
        Index("uq_payment_gas_jobs_sweep_job", "sweep_job_id", unique=True, postgresql_where=text("sweep_job_id IS NOT NULL")),
        Index("idx_payment_gas_jobs_status", "status", "created_at"),
        Index("idx_payment_gas_jobs_due", "status", "next_attempt_at", "created_at"),
        Index("idx_payment_gas_jobs_lease", "locked_until"),
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True)
    payment_intent_id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), ForeignKey("payment_intents.id"), nullable=False)
    sweep_job_id: Mapped[uuid.UUID | None] = mapped_column(Uuid(as_uuid=True), ForeignKey("payment_sweep_jobs.id"), nullable=True)
    chain_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    receive_address: Mapped[str] = mapped_column(String(42), nullable=False)
    amount_wei: Mapped[Decimal] = mapped_column(Numeric(78, 0), nullable=False)
    idempotency_key: Mapped[str] = mapped_column(String(128), nullable=False, unique=True)
    status: Mapped[str] = mapped_column(String(20), nullable=False, server_default=text("'queued'"))
    tx_hash: Mapped[str | None] = mapped_column(String(66))
    attempt_count: Mapped[int] = mapped_column(Integer, nullable=False, server_default=text("0"))
    sender_address: Mapped[str | None] = mapped_column(String(42))
    nonce: Mapped[int | None] = mapped_column(BigInteger)
    intent_version: Mapped[int] = mapped_column(Integer, nullable=False, server_default=text("1"))
    intent_hash: Mapped[str | None] = mapped_column(CHAR(64))
    transaction_intent: Mapped[dict[str, Any] | None] = mapped_column(JSONB)
    fee_limit_wei: Mapped[Decimal | None] = mapped_column(Numeric(78, 0))
    next_attempt_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    locked_by: Mapped[str | None] = mapped_column(String(128))
    locked_until: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    lease_generation: Mapped[int] = mapped_column(BigInteger, nullable=False, server_default=text("0"))
    last_error_code: Mapped[str | None] = mapped_column(String(64))
    last_error_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    broadcast_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    confirmed_block_number: Mapped[int | None] = mapped_column(BigInteger)
    confirmed_block_hash: Mapped[str | None] = mapped_column(String(66))
    confirmed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())


class PaymentSweepJob(Base):
    __tablename__ = "payment_sweep_jobs"
    __table_args__ = (
        CheckConstraint("chain_id > 0", name="ck_payment_sweep_jobs_chain_id"),
        CheckConstraint("amount_atomic > 0", name="ck_payment_sweep_jobs_amount"),
        CheckConstraint("attempt_count >= 0", name="ck_payment_sweep_jobs_attempt_count"),
        CheckConstraint("nonce IS NULL OR nonce >= 0", name="ck_payment_sweep_jobs_nonce"),
        CheckConstraint("intent_version > 0", name="ck_payment_sweep_jobs_intent_version"),
        CheckConstraint("lease_generation >= 0", name="ck_payment_sweep_jobs_lease_generation"),
        CheckConstraint("tx_hash IS NULL OR tx_hash ~ '^0x[a-fA-F0-9]{64}$'", name="ck_payment_sweep_jobs_tx_hash"),
        CheckConstraint("from_address ~ '^0x[a-fA-F0-9]{40}$'", name="ck_payment_sweep_jobs_sender"),
        CheckConstraint("to_address ~ '^0x[a-fA-F0-9]{40}$'", name="ck_payment_sweep_jobs_receiver"),
        CheckConstraint("confirmed_block_hash IS NULL OR confirmed_block_hash ~ '^0x[a-fA-F0-9]{64}$'", name="ck_payment_sweep_jobs_confirmed_hash"),
        Index("uq_payment_sweep_jobs_payment_intent", "payment_intent_id", unique=True),
        Index("idx_payment_sweep_jobs_status", "status", "created_at"),
        Index("idx_payment_sweep_jobs_due", "status", "next_attempt_at", "created_at"),
        Index("idx_payment_sweep_jobs_lease", "locked_until"),
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True)
    payment_intent_id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), ForeignKey("payment_intents.id"), nullable=False)
    chain_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    token_contract: Mapped[str] = mapped_column(String(42), nullable=False)
    from_address: Mapped[str] = mapped_column(String(42), nullable=False)
    to_address: Mapped[str] = mapped_column(String(42), nullable=False)
    amount_atomic: Mapped[Decimal] = mapped_column(Numeric(78, 0), nullable=False)
    idempotency_key: Mapped[str] = mapped_column(String(128), nullable=False, unique=True)
    status: Mapped[str] = mapped_column(String(20), nullable=False, server_default=text("'queued'"))
    tx_hash: Mapped[str | None] = mapped_column(String(66))
    attempt_count: Mapped[int] = mapped_column(Integer, nullable=False, server_default=text("0"))
    nonce: Mapped[int | None] = mapped_column(BigInteger)
    intent_version: Mapped[int] = mapped_column(Integer, nullable=False, server_default=text("1"))
    intent_hash: Mapped[str | None] = mapped_column(CHAR(64))
    transaction_intent: Mapped[dict[str, Any] | None] = mapped_column(JSONB)
    fee_limit_wei: Mapped[Decimal | None] = mapped_column(Numeric(78, 0))
    next_attempt_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    locked_by: Mapped[str | None] = mapped_column(String(128))
    locked_until: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    lease_generation: Mapped[int] = mapped_column(BigInteger, nullable=False, server_default=text("0"))
    last_error_code: Mapped[str | None] = mapped_column(String(64))
    last_error_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    broadcast_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    receipt_status: Mapped[int | None] = mapped_column(SmallInteger)
    confirmed_block_number: Mapped[int | None] = mapped_column(BigInteger)
    confirmed_block_hash: Mapped[str | None] = mapped_column(String(66))
    confirmed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())


class PaymentOperationEvent(Base):
    __tablename__ = "payment_operation_events"
    __table_args__ = (
        CheckConstraint("operation_type IN ('gas','sweep')", name="ck_payment_operation_events_type"),
        Index("idx_payment_operation_events_operation", "operation_type", "operation_id", "created_at"),
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    operation_type: Mapped[str] = mapped_column(String(16), nullable=False)
    operation_id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), nullable=False)
    old_status: Mapped[str | None] = mapped_column(String(20))
    new_status: Mapped[str] = mapped_column(String(20), nullable=False)
    actor: Mapped[str] = mapped_column(String(64), nullable=False)
    reason: Mapped[str | None] = mapped_column(Text)
    evidence: Mapped[dict[str, Any] | None] = mapped_column(JSONB)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
