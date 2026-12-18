"""Tape/clock Useful producers (Data.md: hour_et, weekday, off_hours, secs_since_market_open)."""

from __future__ import annotations

from datetime import datetime
from zoneinfo import ZoneInfo

from polymarket_insider_tracker.ingestor.archive.core_bias import FIELD_OK
from polymarket_insider_tracker.ingestor.archive.core_producers import ProducerResult

__all__ = ["produce_clock_useful"]

_ET = ZoneInfo("America/New_York")
_OFF_HOURS_START = 18  # 18:00 ET inclusive through next morning
_OFF_HOURS_END = 9  # before 09:00 ET
_WEEKEND = frozenset({5, 6})  # Sat/Sun


def produce_clock_useful(
    *,
    trade_ts: datetime,
    market_open_ts: datetime | None,
) -> ProducerResult:
    """Eastern calendar fields + seconds since market open."""
    local = _as_eastern(trade_ts)
    hour = local.hour
    weekday = local.weekday()
    off_hours = _is_off_hours(hour=hour, weekday=weekday)
    open_secs, open_status = _secs_since_open(trade_ts, market_open_ts)
    values = {
        "hour_et": hour,
        "weekday": weekday,
        "off_hours": off_hours,
        "secs_since_market_open": open_secs,
    }
    field_status = {
        "hour_et": FIELD_OK,
        "weekday": FIELD_OK,
        "off_hours": FIELD_OK,
        "secs_since_market_open": open_status,
    }
    status = "ready" if open_status == FIELD_OK else "partial"
    return ProducerResult(status=status, values=values, field_status=field_status)


def _as_eastern(trade_ts: datetime) -> datetime:
    if trade_ts.tzinfo is None:
        return trade_ts.replace(tzinfo=_ET)
    return trade_ts.astimezone(_ET)


def _is_off_hours(*, hour: int, weekday: int) -> bool:
    if weekday in _WEEKEND:
        return True
    return hour >= _OFF_HOURS_START or hour < _OFF_HOURS_END


def _secs_since_open(
    trade_ts: datetime, market_open_ts: datetime | None
) -> tuple[int | None, str]:
    if market_open_ts is None:
        return None, "market_open_missing"
    delta = trade_ts - market_open_ts
    return int(delta.total_seconds()), FIELD_OK
