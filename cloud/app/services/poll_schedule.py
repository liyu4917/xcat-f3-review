# -*- coding: utf-8 -*-
"""第四刀：分时段轮询间隔计算（北京时间，可配置）。

只决定「多久去链上问一次」，不碰确认数/连续性扫描/防重复入账的安全逻辑。
白天 8:00–23:00 快扫（默认 6s），夜间慢扫（默认 18s）。
时区用 zoneinfo，配置为空或无效时回退 Asia/Shanghai，绝不因配置错误抛异常打挂 worker。
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from ..config import settings

_FALLBACK_TZ = "Asia/Shanghai"
# 北京时间无夏令时，固定 UTC+8 偏移与 zoneinfo 完全等价；
# Windows 常缺 tzdata 包导致 ZoneInfo 不可用，故固定偏移作为可靠回退，零依赖。
_BEIJING = timezone(timedelta(hours=8), "Asia/Shanghai")


def _tz():
    name = (getattr(settings, "BSC_POLL_TIMEZONE", "") or "").strip() or _FALLBACK_TZ
    if name == _FALLBACK_TZ:
        return _BEIJING
    try:
        return ZoneInfo(name)
    except (ZoneInfoNotFoundError, ValueError, KeyError, ModuleNotFoundError):
        return _BEIJING


def current_interval(*, now: datetime | None = None) -> dict:
    """返回当前时段与应使用的轮询间隔。

    :param now: 可注入的带时区时间，用于测试；None 表示取当前真实时间。
    :return: {phase, interval_seconds, day_start, day_end, timezone, day_interval, night_interval}
    """
    tz = _tz()
    moment = (now.astimezone(tz) if now is not None else datetime.now(tz))
    hour = int(moment.hour)

    day_start = int(settings.BSC_POLL_DAY_START_HOUR)
    day_end = int(settings.BSC_POLL_DAY_END_HOUR)
    day_iv = float(settings.BSC_POLL_DAY_INTERVAL_SECONDS)
    night_iv = float(settings.BSC_POLL_NIGHT_INTERVAL_SECONDS)

    # day_end=24 表示到午夜；start<end 为普通白天窗口，夜间跨午夜
    in_day = (hour >= day_start) and (hour < day_end if day_end <= 24 else True)
    phase = "day" if in_day else "night"
    return {
        "phase": phase,
        "interval_seconds": day_iv if in_day else night_iv,
        "day_start": day_start,
        "day_end": day_end,
        "day_interval_seconds": day_iv,
        "night_interval_seconds": night_iv,
        "timezone": str(getattr(settings, "BSC_POLL_TIMEZONE", "") or _FALLBACK_TZ),
        "local_time": moment.strftime("%Y-%m-%d %H:%M:%S"),
    }
