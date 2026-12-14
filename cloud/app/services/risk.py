# -*- coding: utf-8 -*-
"""整改 P1：代理反作弊风险评分（纯逻辑 + 留痕）。

原则（审核报告维度 3）：
- 不凭单一条件（如同 IP）判死：家庭/公司/VPS 可能共用 IP。
- 多维度累加评分，达到阈值 → 标记待审核，异常佣金不自动可提现。
- 只记录风险事件和建议动作，不做自动封号（封号由超管人工决定）。

检测维度（可按需扩展，均为"信号"而非"定罪"）：
- same_mt5_account：同一 MT5 账号出现在多个 user → 高危
- self_referral：代理邀请了自己 / 循环邀请 → 高危
- batch_activation：短时间批量激活 → 中危
- shared_payment_source：多个新账号同一支付来源 → 中危（仅标记）
- shared_ip：同 IP 多账号 → 低危（仅加分，不单独定罪）
"""
from __future__ import annotations

import uuid
from dataclasses import dataclass, field

from sqlalchemy.ext.asyncio import AsyncSession

from ..guard_models import RiskEvent
from ..models import utcnow

# 评分权重
WEIGHTS = {
    "same_mt5_account": 40,
    "self_referral": 40,
    "batch_activation": 20,
    "shared_payment_source": 15,
    "shared_ip": 5,
}
HOLD_THRESHOLD = 40  # 达到此分 → 佣金进待审核、不可提现


@dataclass
class RiskVerdict:
    score: int
    signals: list[str] = field(default_factory=list)
    hold: bool = False  # 是否冻结佣金待审核

    def as_dict(self) -> dict:
        return {"score": self.score, "signals": self.signals, "hold": self.hold}


def score_signals(signals: list[str]) -> RiskVerdict:
    """纯函数：按信号累加评分，判断是否冻结。"""
    known = [s for s in signals if s in WEIGHTS]
    score = min(100, sum(WEIGHTS[s] for s in known))
    return RiskVerdict(score=score, signals=known, hold=score >= HOLD_THRESHOLD)


async def record_risk(
    db: AsyncSession, *, user_id, order_id=None, verdict: RiskVerdict,
) -> RiskEvent:
    """记录风险事件（调用方 commit）。"""
    import json
    ev = RiskEvent(
        id=uuid.uuid4(), user_id=user_id, order_id=order_id,
        event_type="activation_risk", score=verdict.score,
        detail_json=json.dumps({"signals": verdict.signals, "hold": verdict.hold}, ensure_ascii=False),
        status="hold" if verdict.hold else "open",
    )
    db.add(ev)
    await db.flush()
    return ev
