# -*- coding: utf-8 -*-
"""整改 P0：统一资金账本服务。

所有钱包余额变更必须经过本模块，遵守：
- 入账(credit)：先还债（debt 优先），剩余进 available；写不可变流水一次。
- 回冲(reversal/debit)：优先扣 available，不足扣 debt 记录负债（绝不出现负余额）。
- 提现冻结：available -> frozen；打款完成 frozen 扣减；拒绝则 frozen -> available。
- 幂等：idempotency_key 唯一，重复调用返回已有结果，绝不重复入账。
- 事务：调用方负责在单个 AsyncSession 事务内提交；本模块只操作 ORM 对象。

不变量（每一步后都成立）：available >= 0, frozen >= 0, debt >= 0。
"""
from __future__ import annotations

import uuid
from decimal import Decimal

from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from ..ledger_models import Wallet, WalletLedger

ZERO = Decimal("0")


def _d(v) -> Decimal:
    """统一转 Decimal，避免 float 混入。"""
    if isinstance(v, Decimal):
        return v
    return Decimal(str(v))


async def get_or_create_wallet(db: AsyncSession, user_id) -> Wallet:
    w = await db.get(Wallet, user_id)
    if w is None:
        w = Wallet(
            user_id=user_id,
            available_usdt=ZERO, frozen_usdt=ZERO, debt_usdt=ZERO,
            lifetime_earned_usdt=ZERO, lifetime_withdrawn_usdt=ZERO, version=0,
        )
        db.add(w)
        # flush 以便并发下第二个请求撞主键唯一约束时能被发现
        try:
            await db.flush()
        except IntegrityError:
            await db.rollback()
            w = await db.get(Wallet, user_id)
            if w is None:  # pragma: no cover - 极端并发
                raise
    return w


async def _idem_exists(db: AsyncSession, key: str) -> bool:
    return await db.scalar(
        select(WalletLedger.id).where(WalletLedger.idempotency_key == key)
    ) is not None


def _new_ledger(
    *, user_id, order_id, direction, amount, business_type,
    idempotency_key, source_ref=None, reverse_of=None, balance_after=ZERO, note=None
) -> WalletLedger:
    return WalletLedger(
        id=uuid.uuid4(), user_id=user_id, order_id=order_id,
        direction=direction, amount_usdt=_d(amount), business_type=business_type,
        idempotency_key=idempotency_key, source_ref=source_ref, reverse_of=reverse_of,
        balance_after_usdt=_d(balance_after), note=note,
    )


async def credit(
    db: AsyncSession, *, user_id, amount, business_type, idempotency_key,
    order_id=None, source_ref=None, note=None, count_earned=True,
) -> tuple[Wallet, WalletLedger | None]:
    """入账：先偿还负债，剩余进可用余额。幂等。

    返回 (wallet, ledger)；若幂等键已存在，ledger=None 表示本次未产生新流水。
    """
    amount = _d(amount)
    if amount <= 0:
        raise ValueError("credit amount must be positive")
    if await _idem_exists(db, idempotency_key):
        return await get_or_create_wallet(db, user_id), None

    w = await get_or_create_wallet(db, user_id)
    debt = _d(w.debt_usdt)
    avail = _d(w.available_usdt)

    to_debt = min(amount, debt) if debt > 0 else ZERO
    to_avail = amount - to_debt
    debt -= to_debt
    avail += to_avail

    if count_earned:
        w.lifetime_earned_usdt = _d(w.lifetime_earned_usdt) + amount
    w.debt_usdt = debt
    w.available_usdt = avail
    w.version = int(w.version or 0) + 1

    ledger = _new_ledger(
        user_id=user_id, order_id=order_id, direction="credit", amount=amount,
        business_type=business_type, idempotency_key=idempotency_key,
        source_ref=source_ref, balance_after=avail, note=note,
    )
    db.add(ledger)
    return w, ledger


async def debit(
    db: AsyncSession, *, user_id, amount, business_type, idempotency_key,
    order_id=None, source_ref=None, reverse_of=None, note=None,
    allow_debt=True,
) -> tuple[Wallet, WalletLedger | None]:
    """出账 / 回冲：优先扣可用余额，不足部分记负债（不产生负数余额）。

    allow_debt=False 时（如提现冻结）余额不足直接抛错，不允许透支。
    """
    amount = _d(amount)
    if amount <= 0:
        raise ValueError("debit amount must be positive")
    if await _idem_exists(db, idempotency_key):
        return await get_or_create_wallet(db, user_id), None

    w = await get_or_create_wallet(db, user_id)
    avail = _d(w.available_usdt)
    debt = _d(w.debt_usdt)

    from_avail = min(amount, avail)
    avail -= from_avail
    shortfall = amount - from_avail
    if shortfall > 0:
        if not allow_debt:
            raise InsufficientBalance(
                f"available={avail} < amount={amount}"
            )
        debt += shortfall  # 记负债，余额保持非负

    w.available_usdt = avail
    w.debt_usdt = debt
    w.version = int(w.version or 0) + 1

    ledger = _new_ledger(
        user_id=user_id, order_id=order_id, direction="debit", amount=amount,
        business_type=business_type, idempotency_key=idempotency_key,
        source_ref=source_ref, reverse_of=reverse_of, balance_after=avail, note=note,
    )
    db.add(ledger)
    return w, ledger


async def freeze_for_withdraw(
    db: AsyncSession, *, user_id, amount, idempotency_key, order_id=None
) -> Wallet:
    """提现申请：available -> frozen。负债未清偿或余额不足都拒绝。"""
    amount = _d(amount)
    w = await get_or_create_wallet(db, user_id)
    if _d(w.debt_usdt) > 0:
        raise InsufficientBalance("debt outstanding; withdraw forbidden")
    if _d(w.available_usdt) < amount:
        raise InsufficientBalance("available < amount")
    if await _idem_exists(db, idempotency_key):
        return w

    w.available_usdt = _d(w.available_usdt) - amount
    w.frozen_usdt = _d(w.frozen_usdt) + amount
    w.version = int(w.version or 0) + 1
    db.add(_new_ledger(
        user_id=user_id, order_id=order_id, direction="debit", amount=amount,
        business_type="withdraw_freeze", idempotency_key=idempotency_key,
        balance_after=w.available_usdt,
    ))
    return w


async def release_withdraw(
    db: AsyncSession, *, user_id, amount, idempotency_key, payout_success: bool,
    order_id=None,
) -> Wallet:
    """提审核结果：成功则 frozen 扣减(burn)，失败则 frozen 退回 available。"""
    amount = _d(amount)
    if await _idem_exists(db, idempotency_key):
        return await get_or_create_wallet(db, user_id)
    w = await get_or_create_wallet(db, user_id)
    if _d(w.frozen_usdt) < amount:
        raise InsufficientBalance("frozen < amount")
    w.frozen_usdt = _d(w.frozen_usdt) - amount
    if payout_success:
        w.lifetime_withdrawn_usdt = _d(w.lifetime_withdrawn_usdt) + amount
        btype = "withdraw_burn"
    else:
        w.available_usdt = _d(w.available_usdt) + amount
        btype = "withdraw_release"
    w.version = int(w.version or 0) + 1
    db.add(_new_ledger(
        user_id=user_id, order_id=order_id, direction="debit" if payout_success else "credit",
        amount=amount, business_type=btype, idempotency_key=idempotency_key,
        balance_after=w.available_usdt,
    ))
    return w


class InsufficientBalance(RuntimeError):
    pass
