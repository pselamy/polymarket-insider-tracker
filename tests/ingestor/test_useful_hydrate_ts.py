"""Hydrate epoch timestamps must feed Useful dormancy / last-trade fields."""

from __future__ import annotations

from datetime import UTC, datetime

from polymarket_insider_tracker.ingestor.archive.useful_snapshot_build import _hydrate_ts


def test_hydrate_ts_accepts_epoch_seconds() -> None:
    hydrate = {"last_trade_ts": 1_764_547_200}
    parsed = _hydrate_ts(hydrate, "last_trade_ts")
    assert parsed == datetime(2025, 12, 1, tzinfo=UTC)


def test_hydrate_ts_rejects_bool() -> None:
    assert _hydrate_ts({"last_trade_ts": True}, "last_trade_ts") is None
