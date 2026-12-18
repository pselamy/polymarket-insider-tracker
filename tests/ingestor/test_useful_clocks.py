"""Clock/calendar Useful producers (Data.md names)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from polymarket_insider_tracker.ingestor.archive.useful_clocks import produce_clock_useful


def test_eastern_clock_fields() -> None:
    # 2026-12-17 19:30 UTC = 14:30 ET Thursday
    trade_ts = datetime(2026, 12, 17, 19, 30, tzinfo=UTC)
    open_ts = datetime(2026, 12, 17, 15, 0, tzinfo=UTC)
    end_ts = open_ts + timedelta(hours=12)
    result = produce_clock_useful(
        trade_ts=trade_ts, market_open_ts=open_ts, market_end_ts=end_ts
    )
    assert result.values["hour_et"] == 14
    assert result.values["weekday"] == 3  # Thursday
    assert result.values["off_hours"] is False
    assert result.values["secs_since_market_open"] == 4 * 3600 + 30 * 60
    assert result.field_status["secs_since_market_open"] == "ok"
    assert result.values["insider_knowledge_phase"] == "mid"
    assert result.field_status["insider_knowledge_phase"] == "ok"


def test_off_hours_weekend() -> None:
    trade_ts = datetime(2026, 12, 19, 15, 0, tzinfo=UTC)  # Saturday
    result = produce_clock_useful(trade_ts=trade_ts, market_open_ts=None)
    assert result.values["off_hours"] is True
    assert result.values["secs_since_market_open"] is None
    assert result.field_status["secs_since_market_open"] == "market_open_missing"
    assert result.values["insider_knowledge_phase"] is None
    assert result.field_status["insider_knowledge_phase"] == "lifecycle_bounds_missing"


def test_knowledge_phase_early_late() -> None:
    open_ts = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    end_ts = open_ts + timedelta(days=9)
    early = produce_clock_useful(
        trade_ts=open_ts + timedelta(days=1),
        market_open_ts=open_ts,
        market_end_ts=end_ts,
    )
    late = produce_clock_useful(
        trade_ts=open_ts + timedelta(days=8),
        market_open_ts=open_ts,
        market_end_ts=end_ts,
    )
    assert early.values["insider_knowledge_phase"] == "early"
    assert late.values["insider_knowledge_phase"] == "late"
