"""Useful aggregates reuse strong fingerprint match-once semantics."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal

from polymarket_insider_tracker.ingestor.archive.fingerprint import dedupe_by_strong_fingerprint
from polymarket_insider_tracker.ingestor.archive.useful_market_counts import (
    MarketCountFill,
    produce_market_count_useful,
)


def test_shared_strong_fingerprint_counts_once() -> None:
    now = datetime(2026, 12, 17, 12, 0, tzinfo=UTC)
    # Maker+taker style: two obs, one strong fp
    keyed = [
        ("obs1", "shared", "strong"),
        ("obs2", "shared", "strong"),
        ("obs3", "other", "strong"),
    ]
    kept = dedupe_by_strong_fingerprint(keyed)
    assert len(kept) == 2
    priors = [
        MarketCountFill(
            trade_ts=now - timedelta(minutes=1),
            proxy_wallet="m",
            notional_usdc=Decimal("1"),
            fill_fingerprint="shared",
            strength="strong",
        ),
        MarketCountFill(
            trade_ts=now - timedelta(minutes=1),
            proxy_wallet="t",
            notional_usdc=Decimal("1"),
            fill_fingerprint="shared",
            strength="strong",
        ),
    ]
    result = produce_market_count_useful(
        trade_ts=now, notional_usdc=Decimal("1"), priors=priors
    )
    assert result.values["trades_10m"] == 1
