# -*- coding: utf-8 -*-
"""整改 P1：持仓上云 + 平仓保护状态机（纯逻辑，不碰快车道）。

用户拍板的核心规则：
- 只要跟单账号还有单在，订阅（含推广价）延续；账号完全空仓，订阅才结束。
- 判断依据是客观持仓状态，不依赖用户手动操作。
- 免费与折扣同等受保护。

审核报告补充的可执行性约束：
- 不能靠 position_count=0 直接判空仓：必须验证快照完整性、新鲜度、账户身份。
- 快照有单调递增 seq，拒旧覆盖新。
- 断线/超时/上报失败 → UNKNOWN，不得当空仓 → 进入待核验（保守保留保护）。
- 部分平仓（count>0 或 volume>0）继续保护。
- 结束订阅 ≠ 删除映射/历史记录。

状态：
  NORMAL        正常订阅
  PROTECTING    推广下架/到期但有持仓 → 保留平仓管理、停新开仓
  PENDING_CHECK 持仓状态未知 → 待核验，保守保留
  ENDED         确认空仓 → 结束延续资格
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from ..guard_models import AccountPositionSnapshot
from ..models import utcnow

DEFAULT_FRESH_SECONDS = 90  # 快照新鲜度阈值，超过视为 STALE


def _as_utc(dt: datetime) -> datetime:
    if dt is None:
        return utcnow()
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt


@dataclass
class PositionVerdict:
    state: str            # NORMAL / PROTECTING / PENDING_CHECK / ENDED
    is_flat: bool         # 是否确认空仓
    reason: str           # fresh_zero / has_position / stale / offline / no_snapshot
    seq: int = 0
    age_seconds: float = 0.0

    def as_dict(self) -> dict:
        return {
            "state": self.state, "is_flat": self.is_flat,
            "reason": self.reason, "seq": self.seq,
            "age_seconds": round(self.age_seconds, 1),
        }


def judge_snapshot(
    snap: AccountPositionSnapshot | None,
    *,
    now: datetime | None = None,
    fresh_seconds: int = DEFAULT_FRESH_SECONDS,
    subscription_active: bool = True,
) -> PositionVerdict:
    """纯函数：根据最近一次快照判定平仓保护状态。便于单测。

    规则：
    - 无快照 → PENDING_CHECK（不能证明空仓）
    - 快照过期 → PENDING_CHECK
    - 断线/unknown → PENDING_CHECK
    - count>0 或 volume>0 → PROTECTING（有持仓）
    - 新鲜+在线+count=0+volume=0 → ENDED（确认空仓）
    - 订阅仍有效且未宣布下架 → NORMAL（正常，不需要保护判定）
    """
    now = _as_utc(now)
    if snap is None:
        return PositionVerdict("PENDING_CHECK", False, "no_snapshot")

    age = (now - _as_utc(snap.snapshot_at)).total_seconds()
    if age < 0 or age > fresh_seconds:
        return PositionVerdict("PENDING_CHECK", False, "stale", snap.seq, age)
    if snap.connection_status != "online":
        return PositionVerdict("PENDING_CHECK", False, "offline", snap.seq, age)

    has_pos = int(snap.position_count) > 0 or float(snap.position_volume) > 0
    if has_pos:
        return PositionVerdict("PROTECTING", False, "has_position", snap.seq, age)

    # 新鲜 + 在线 + 零持仓
    if subscription_active:
        return PositionVerdict("NORMAL", True, "fresh_zero", snap.seq, age)
    return PositionVerdict("ENDED", True, "fresh_zero", snap.seq, age)


async def latest_snapshot(
    db: AsyncSession, mapping_id: str
) -> AccountPositionSnapshot | None:
    """取某映射最新序号的快照。"""
    return await db.scalar(
        select(AccountPositionSnapshot)
        .where(AccountPositionSnapshot.mapping_id == mapping_id)
        .order_by(AccountPositionSnapshot.seq.desc())
        .limit(1)
    )


async def record_snapshot(
    db: AsyncSession, *, user_id, mapping_id, source_key, from_account,
    broker_server, seq, position_count, position_volume, connection_status,
    snapshot_at, subscription_id=None, note=None,
) -> tuple[AccountPositionSnapshot, bool]:
    """写入持仓快照。旧序号直接拒绝（防覆盖），返回 (快照, 是否新增)。

    调用方负责 commit。重复 seq 视为幂等返回已有快照。
    """
    existing = await db.scalar(
        select(AccountPositionSnapshot).where(
            AccountPositionSnapshot.mapping_id == mapping_id,
            AccountPositionSnapshot.seq == seq,
        )
    )
    if existing is not None:
        return existing, False

    latest = await latest_snapshot(db, mapping_id)
    if latest is not None and seq <= int(latest.seq):
        # 旧快照：保留最新，不写入
        return latest, False

    snap = AccountPositionSnapshot(
        id=__import__("uuid").uuid4(),
        user_id=user_id, subscription_id=subscription_id,
        mapping_id=mapping_id, source_key=source_key,
        from_account=from_account, broker_server=broker_server,
        seq=seq, position_count=position_count, position_volume=position_volume,
        connection_status=connection_status, snapshot_at=snapshot_at, note=note,
    )
    db.add(snap)
    await db.flush()
    return snap, True
