# -*- coding: utf-8 -*-
"""收益统计服务（V0.5，第二刀）

从 signal_deals / signal_account_meta 读出成交行，在内存里按第一刀 L1 口径计算收益。
算法与 engine/performance.py 的 compute_stats 保持一致，只是数据源从 SQLite 换成
SQLAlchemy 行（PostgreSQL / SQLite 通吃）。

口径（第一版 L1 简化口径，数据来自真实成交）：
  - 只统计平仓成交 (entry OUT / OUT_BY) 的 profit+swap+commission
  - 累计净收益 = Σ 所有平仓成交净额
  - 胜率 = 盈利平仓笔数 / 平仓总笔数
  - 净值曲线 = 期初余额 + 按时间累计净收益
  - 最大回撤 = 净值曲线峰值到谷值最大跌幅
  - 盈亏比 = 盈利总额 / |亏损总额|
  注：V1.5.4 单位净值法/份额账本/Credit 扣除是后续升级项。
"""
from __future__ import annotations

from datetime import datetime
from decimal import Decimal
from typing import Any, Iterable


def _f(v: Any) -> float:
    try:
        return float(v)
    except (TypeError, ValueError):
        return 0.0


def compute_stats(
    source_key: str,
    deals: Iterable[dict],
    meta: dict | None,
) -> dict:
    """按 source_key 的成交行与账号元信息计算收益报告。

    deals: 已按 time_msc 升序排列的 dict 列表，字段含
           time_iso/symbol/side/entry/volume/profit/swap/commission
    meta:  {"account_login","server","currency","balance","as_of"} 或 None
    """
    rows = list(deals)
    if not rows and not meta:
        raise LookupError(f"没有数据: source_key={source_key}")

    currency = (meta or {}).get("currency") or "USD"
    balance = _f((meta or {}).get("balance"))

    closed = [r for r in rows if r.get("entry") in ("OUT", "OUT_BY")]
    net_total = sum(
        _f(r.get("profit")) + _f(r.get("swap")) + _f(r.get("commission"))
        for r in rows
    )

    def deal_net(r: dict) -> float:
        return _f(r.get("profit")) + _f(r.get("swap")) + _f(r.get("commission"))

    wins = [r for r in closed if deal_net(r) > 0]
    losses = [r for r in closed if deal_net(r) <= 0]
    win_rate = (len(wins) / len(closed) * 100) if closed else 0.0

    gross_profit = sum(deal_net(r) for r in wins)
    gross_loss = abs(sum(deal_net(r) for r in losses))
    profit_factor = (gross_profit / gross_loss) if gross_loss > 0 else 0.0

    # 净值曲线：期初权益 + 累计净收益（按平仓时间）
    start_equity = balance - net_total if balance else 0.0
    if start_equity <= 0:
        start_equity = 0.0
    equity_pts: list[dict] = []
    cum = 0.0
    peak = start_equity
    max_dd = 0.0
    for r in closed:
        cum += deal_net(r)
        eq = start_equity + cum
        if eq > peak:
            peak = eq
        dd = (peak - eq) / peak * 100 if peak > 0 else 0.0
        if dd > max_dd:
            max_dd = dd
        equity_pts.append({"t": r.get("time_iso") or "", "v": round(eq, 2)})

    total_return = (net_total / start_equity * 100) if start_equity > 0 else 0.0

    # 每日收益
    daily: dict[str, float] = {}
    for r in closed:
        day = (r.get("time_iso") or "")[:10]
        if not day:
            continue
        daily[day] = daily.get(day, 0.0) + deal_net(r)

    # 月度收益
    monthly: dict[str, dict] = {}
    for r in closed:
        month = (r.get("time_iso") or "")[:7]
        if not month:
            continue
        d = monthly.setdefault(month, {"profit": 0.0, "loss": 0.0, "net": 0.0})
        v = deal_net(r)
        d["net"] += v
        if v > 0:
            d["profit"] += v
        else:
            d["loss"] += v

    # 历史交易（最近 60 笔平仓）
    deal_rows = [
        {
            "time": (r.get("time_iso") or "")[5:16].replace("T", " "),
            "symbol": r.get("symbol") or "",
            "side": r.get("side") or "",
            "volume": round(_f(r.get("volume")), 2),
            "profit": round(deal_net(r), 2),
        }
        for r in reversed(closed[:60])
    ]

    daily_vals = list(daily.values())
    avg_daily_vol = (
        sum(abs(v) for v in daily_vals) / len(daily_vals) if daily_vals else 0.0
    )

    return {
        "source_id": source_key,
        "account_login": (meta or {}).get("account_login") or "",
        "server": (meta or {}).get("server") or "",
        "currency": currency,
        "as_of": (meta or {}).get("as_of") or "",
        "generated_at": datetime.now().isoformat(timespec="seconds"),
        "summary": {
            "total_return_pct": round(total_return, 2),
            "win_rate_pct": round(win_rate, 2),
            "net_profit": round(net_total, 2),
            "closed_deals": len(closed),
            "total_deals": len(rows),
            "max_drawdown_pct": round(-max_dd, 2),
            "profit_factor": round(profit_factor, 2),
            "avg_daily_vol": round(avg_daily_vol, 2),
        },
        "equity_curve": equity_pts,
        "daily": [{"d": d, "v": round(v, 2)} for d, v in sorted(daily.items())],
        "monthly": [
            {"m": m, **{k: round(v, 2) for k, v in vals.items()}}
            for m, vals in sorted(monthly.items(), reverse=True)
        ],
        "deals": deal_rows,
        "data_level": "L1",
        "source_note": "数据来自主账号 MT5 历史成交 (history_deals_get)",
    }
