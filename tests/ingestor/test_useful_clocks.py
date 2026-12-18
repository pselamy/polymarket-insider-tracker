"""Clock/calendar Useful producers (Data.md names)."""

from __future__ import annotations

from datetime import UTC, datetime

from polymarket_insider_tracker.ingestor.archive.useful_clocks import produce_clock_useful


def test_eastern_clock_fields() -> None:
    # 2026-12-17 19:30 UTC = 14:30 ET Thursday
    trade_ts = datetime(2026, 12, 17, 19, 30, tzinfo=UTC)
    open_ts = datetime(2026, 12, 17, 15, 0, tzinfo=UTC)
    result = produce_clock_useful(trade_ts=trade_ts, market_open_ts=open_ts)
    assert result.values["hour_et"] == 14
    assert result.values["weekday"] == 3  # Thursday
    assert result.values["off_hours"] is False
    assert result.values["secs_since_market_open"] == 4 * 3600 + 30 * 60
    assert result.field_status["secs_since_market_open"] == "ok"


def test_off_hours_weekend() -> None:
    trade_ts = datetime(2026, 12, 19, 15, 0, tzinfo=UTC)  # Saturday
    result = produce_clock_useful(trade_ts=trade_ts, market_open_ts=None)
    assert result.values["off_hours"] is True
    assert result.values["secs_since_market_open"] is None
    assert result.field_status["secs_since_market_open"] == "market_open_missing"
