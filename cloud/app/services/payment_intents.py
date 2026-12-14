"""Atomic creation of a plan order and its BSC payment intent.

RPC preflight is deliberately performed before the database write transaction.
This module never signs or broadcasts transactions and never persists xpub data.
"""
from __future__ import annotations

import hashlib
import json
import re
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal
from typing import Any, Callable

from sqlalchemy import func, insert, select, text, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.ext.asyncio import AsyncSession

from ..models import Order, PaymentAddressCursor, PaymentIntent, Plan, utcnow
from ..order_numbers import generate_order_no
from .bsc_scanner import (
    BSC_BSC_USD_CONTRACT,
    BSC_BSC_USD_DECIMALS,
    BSC_CHAIN_ID,
    ScannerError,
    Web3BscRpc,
)
from .hd_address_derivation import (
    AddressDerivationError,
    BscHdAddressDeriver,
)

TOKEN_SYMBOL = "BSC-USD"
MAX_NON_HARDENED_INDEX = (1 << 31) - 1
ATOMIC_UNITS_PER_TOKEN = Decimal(10) ** BSC_BSC_USD_DECIMALS
_ADDRESS_RE = re.compile(r"^0x[a-fA-F0-9]{40}$")


class PaymentPreflightError(RuntimeError):
    """Safe error code for unavailable or incomplete payment configuration."""

    def __init__(self, code: str):
        super().__init__(code)
        self.code = code


class PlanUnavailableError(RuntimeError):
    pass


class PendingOrderExistsError(RuntimeError):
    pass


class FreePlanPaymentError(RuntimeError):
    pass


class AddressIndexExhaustedError(RuntimeError):
    pass


@dataclass(frozen=True)
class PaymentPreflight:
    deriver: BscHdAddressDeriver
    scan_from_block: int
    ttl_seconds: int
    required_confirmations: int
    chain_id: int = BSC_CHAIN_ID
    token_contract: str = BSC_BSC_USD_CONTRACT
    token_symbol: str = TOKEN_SYMBOL
    token_decimals: int = BSC_BSC_USD_DECIMALS

    @property
    def wallet_key(self) -> str:
        return self.deriver.wallet_key


def build_payment_preflight(
    config: Any,
    *,
    rpc_factory: Callable[..., Any] = Web3BscRpc,
) -> PaymentPreflight:
    """Validate all fail-closed settings, verify the approved token, and read head."""
    rpc_url = getattr(config, "BSC_RPC_URL", "")
    endpoints_raw = getattr(config, "BSC_RPC_ENDPOINTS", "")
    wallet_key = getattr(config, "BSC_WALLET_KEY_ID", "")
    xpub_secret = getattr(config, "BSC_WALLET_XPUB", None)
    ttl_seconds = getattr(config, "BSC_PAYMENT_INTENT_TTL_SECONDS", None)
    required_confirmations = getattr(config, "BSC_REQUIRED_CONFIRMATIONS", None)
    timeout_seconds = getattr(config, "BSC_RPC_TIMEOUT_SECONDS", 8.0)

    has_endpoints = isinstance(endpoints_raw, str) and bool(endpoints_raw.strip())
    if not has_endpoints and (not isinstance(rpc_url, str) or not rpc_url.strip()):
        raise PaymentPreflightError("rpc_not_configured")
    if not isinstance(wallet_key, str) or not wallet_key.strip():
        raise PaymentPreflightError("wallet_key_not_configured")
    if xpub_secret is None or not callable(getattr(xpub_secret, "get_secret_value", None)):
        raise PaymentPreflightError("wallet_xpub_not_configured")
    if not isinstance(ttl_seconds, int) or isinstance(ttl_seconds, bool) or ttl_seconds <= 0:
        raise PaymentPreflightError("payment_ttl_not_configured")
    if (
        not isinstance(required_confirmations, int)
        or isinstance(required_confirmations, bool)
        or required_confirmations <= 0
    ):
        raise PaymentPreflightError("confirmations_not_configured")

    try:
        deriver = BscHdAddressDeriver(
            wallet_key=wallet_key.strip(),
            account_xpub=xpub_secret.get_secret_value(),
        )
        # 第四刀：rpc_factory 支持两种形态——零参工厂(故障切换客户端) 或 旧式(endpoint, timeout)
        import inspect
        try:
            sig = inspect.signature(rpc_factory)
            req = sum(
                1 for p in sig.parameters.values()
                if p.default is inspect.Parameter.empty
                and p.kind in (p.POSITIONAL_ONLY, p.POSITIONAL_OR_KEYWORD)
            )
        except (ValueError, TypeError):
            req = 1
        rpc = rpc_factory() if req == 0 else rpc_factory(rpc_url.strip(), timeout_seconds=timeout_seconds)
        rpc.verify_asset()
        head = rpc.get_block_number()
        if isinstance(head, bool) or not isinstance(head, int) or head < 0:
            raise PaymentPreflightError("invalid_rpc_head")
    except PaymentPreflightError:
        raise
    except AddressDerivationError as exc:
        raise PaymentPreflightError(exc.code) from None
    except ScannerError as exc:
        raise PaymentPreflightError(exc.code) from None
    except Exception:
        # Do not echo endpoint URLs, xpubs, provider messages, or configuration.
        raise PaymentPreflightError("payment_preflight_failed") from None

    return PaymentPreflight(
        deriver=deriver,
        scan_from_block=head,
        ttl_seconds=ttl_seconds,
        required_confirmations=required_confirmations,
    )


async def allocate_next_address_index(
    db: AsyncSession,
    *,
    wallet_key: str,
    derivation_path: str,
) -> int:
    """Atomically reserve one never-reused BIP44 external index.

    PostgreSQL in production; SQLite upsert only for local tests. The
    RETURNING-based increment below is supported by both dialects.
    """
    dialect = db.bind.dialect.name if db.bind is not None else "postgresql"
    inserter = pg_insert if dialect == "postgresql" else sqlite_insert
    await db.execute(
        inserter(PaymentAddressCursor)
        .values(
            wallet_key=wallet_key,
            derivation_path=derivation_path,
            next_index=0,
        )
        .on_conflict_do_nothing(
            index_elements=[
                PaymentAddressCursor.wallet_key,
                PaymentAddressCursor.derivation_path,
            ]
        )
    )
    result = await db.execute(
        update(PaymentAddressCursor)
        .where(
            PaymentAddressCursor.wallet_key == wallet_key,
            PaymentAddressCursor.derivation_path == derivation_path,
            PaymentAddressCursor.next_index <= MAX_NON_HARDENED_INDEX,
        )
        .values(
            next_index=PaymentAddressCursor.next_index + 1,
            updated_at=func.now(),
        )
        .returning(PaymentAddressCursor.next_index - 1)
    )
    index = result.scalar_one_or_none()
    if index is None:
        raise AddressIndexExhaustedError("address_index_exhausted")
    return int(index)


def build_plan_snapshot(plan: Plan, *, created_at: datetime) -> tuple[dict[str, Any], str]:
    """Create a stable, hashable snapshot using decimal strings (never floats)."""
    price = Decimal(plan.price_usdt)
    snapshot = {
        "snapshot_schema_version": 1,
        "plan_id": int(plan.id),
        "plan_code": plan.code,
        "plan_name": plan.name,
        "price_usdt": format(price, "f"),
        "duration_days": int(plan.duration_days),
        "quota_accounts": int(plan.quota_accounts),
        "quota_sources": int(plan.quota_sources),
        "quota_devices": int(plan.quota_devices),
        "snapshot_created_at": created_at.isoformat(),
    }
    canonical = json.dumps(
        snapshot, ensure_ascii=False, sort_keys=True, separators=(",", ":")
    )
    return snapshot, hashlib.sha256(canonical.encode("utf-8")).hexdigest()


async def create_order_and_payment_intent(
    db: AsyncSession,
    *,
    user_id: uuid.UUID,
    plan_id: int,
    preflight: PaymentPreflight,
    now: datetime | None = None,
) -> tuple[Order, PaymentIntent]:
    """Create order, frozen plan snapshot, cursor reservation and intent atomically.

    The caller MUST wrap this function in one database transaction. RPC is never
    called here; all network preflight has already completed.
    """
    created_at = now or utcnow()
    plan = await db.scalar(
        select(Plan)
        .where(Plan.id == plan_id, Plan.is_listed.is_(True))
        .with_for_update(read=True)
    )
    if plan is None:
        raise PlanUnavailableError("plan_unavailable")

    existing_pending = await db.scalar(
        select(Order.id)
        .where(
            Order.user_id == user_id,
            Order.order_type == "plan",
            Order.plan_id == plan.id,
            Order.status == "pending",
        )
        .limit(1)
    )
    if existing_pending is not None:
        raise PendingOrderExistsError("pending_order_exists")

    price = Decimal(plan.price_usdt)
    if price <= 0:
        raise FreePlanPaymentError("free_plan_not_payable")
    expected_atomic = price * ATOMIC_UNITS_PER_TOKEN
    if expected_atomic != expected_atomic.to_integral_value():
        raise FreePlanPaymentError("invalid_plan_amount")
    expected_atomic = expected_atomic.to_integral_value()
    if expected_atomic <= 0:
        raise FreePlanPaymentError("invalid_plan_amount")

    derivation_path = preflight.deriver.derivation_path
    index = await allocate_next_address_index(
        db,
        wallet_key=preflight.wallet_key,
        derivation_path=derivation_path,
    )
    derived = preflight.deriver.derive(index)
    if (
        derived.wallet_key != preflight.wallet_key
        or derived.derivation_path != derivation_path
        or derived.derivation_index != index
        or not isinstance(derived.address, str)
        or not _ADDRESS_RE.fullmatch(derived.address)
    ):
        raise AddressDerivationError("derived_address_contract_mismatch")

    snapshot, snapshot_hash = build_plan_snapshot(plan, created_at=created_at)
    order_id = uuid.uuid4()
    order = Order(
        id=order_id,
        order_no=generate_order_no("X", created_at),
        user_id=user_id,
        order_type="plan",
        plan_id=plan.id,
        price_usdt=price,
        status="pending",
        note=None,
        created_at=created_at,
        paid_at=None,
        plan_snapshot=snapshot,
        plan_snapshot_hash=snapshot_hash,
    )
    # Keep the response object transient: assigning the Plan relationship would
    # cascade-add Order to the ORM session and trigger an unrelated FK autoflush.
    order._plan_name = plan.name
    intent = PaymentIntent(
        id=uuid.uuid4(),
        order_id=order_id,
        user_id=user_id,
        wallet_key=preflight.wallet_key,
        derivation_path=derivation_path,
        derivation_index=index,
        chain_id=preflight.chain_id,
        token_contract=preflight.token_contract,
        token_symbol=preflight.token_symbol,
        token_decimals=preflight.token_decimals,
        receive_address=derived.address,
        expected_amount_atomic=expected_atomic,
        status="created",
        required_confirmations=preflight.required_confirmations,
        current_confirmations=0,
        expires_at=created_at + timedelta(seconds=preflight.ttl_seconds),
        created_at=created_at,
        updated_at=created_at,
        scan_from_block=preflight.scan_from_block,
        scan_through_block=None,
    )
    # Use explicit SQL INSERTs here. The Order metadata references provider
    # tables that are not mapped in this application module; even Core
    # insert(Order) asks SQLAlchemy to resolve those unrelated FK targets.
    # Text SQL keeps the operation inside this same AsyncSession transaction;
    # PostgreSQL still enforces every FK/unique/check constraint.
    await db.execute(
        text(
            """
            INSERT INTO orders (
                id, order_no, user_id, order_type, plan_id, price_usdt,
                status, note, plan_snapshot, plan_snapshot_hash, created_at
            ) VALUES (
                :id, :order_no, :user_id, 'plan', :plan_id, :price_usdt,
                'pending', NULL, CAST(:plan_snapshot AS jsonb),
                :plan_snapshot_hash, :created_at
            )
            """
        ),
        {
            "id": str(order.id),
            "order_no": order.order_no,
            "user_id": str(order.user_id),
            "plan_id": order.plan_id,
            "price_usdt": str(order.price_usdt),
            "plan_snapshot": json.dumps(
                order.plan_snapshot, ensure_ascii=False,
                sort_keys=True, separators=(",", ":"),
            ),
            "plan_snapshot_hash": order.plan_snapshot_hash,
            "created_at": created_at,
        },
    )
    await db.execute(
        text(
            """
            INSERT INTO payment_intents (
                id, order_id, user_id, wallet_key, derivation_path,
                derivation_index, chain_id, token_contract, token_symbol,
                token_decimals, receive_address, expected_amount_atomic,
                received_amount_atomic, status, required_confirmations,
                current_confirmations, expires_at, confirmed_at, created_at,
                updated_at, scan_from_block, scan_through_block
            ) VALUES (
                :id, :order_id, :user_id, :wallet_key, :derivation_path,
                :derivation_index, :chain_id, :token_contract, :token_symbol,
                :token_decimals, :receive_address, :expected_amount_atomic,
                0, 'created', :required_confirmations, 0, :expires_at, NULL,
                :created_at, :updated_at, :scan_from_block, NULL
            )
            """
        ),
        {
            "id": str(intent.id),
            "order_id": str(intent.order_id),
            "user_id": str(intent.user_id),
            "wallet_key": intent.wallet_key,
            "derivation_path": intent.derivation_path,
            "derivation_index": intent.derivation_index,
            "chain_id": intent.chain_id,
            "token_contract": intent.token_contract,
            "token_symbol": intent.token_symbol,
            "token_decimals": intent.token_decimals,
            "receive_address": intent.receive_address,
            "expected_amount_atomic": str(intent.expected_amount_atomic),
            "required_confirmations": intent.required_confirmations,
            "expires_at": intent.expires_at,
            "created_at": created_at,
            "updated_at": created_at,
            "scan_from_block": intent.scan_from_block,
        },
    )

    await db.execute(
        text(
            """
            INSERT INTO payment_status_events (
                payment_intent_id, old_status, new_status, actor, reason, evidence
            ) VALUES (
                :intent_id, NULL, 'created', 'system',
                'order_payment_intent_created', CAST(:evidence AS jsonb)
            )
            """
        ),
        {
            "intent_id": str(intent.id),
            "evidence": json.dumps(
                {
                    "wallet_key": preflight.wallet_key,
                    "derivation_index": index,
                    "scan_from_block": preflight.scan_from_block,
                },
                sort_keys=True,
                separators=(",", ":"),
            ),
        },
    )
    return order, intent
