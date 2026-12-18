"""Market-count Useful producers with fingerprint-once."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal

from polymarket_insider_tracker.ingestor.archive.useful_market_counts import (
    MarketCountFill,
    produce_market_count_useful,
)


def test_window_counts_and_fp_once() -> None:
    now = datetime(2026, 12, 17, 12, 0, tzinfo=UTC)
    priors = [
        MarketCountFill(
            trade_ts=now - timedelta(minutes=5),
            proxy_wallet="a",
            notional_usdc=Decimal("100"),
            fill_fingerprint="fp1",
            strength="strong",
        ),
        MarketCountFill(
            trade_ts=now - timedelta(minutes=4),
            proxy_wallet="b",
            notional_usdc=Decimal("100"),
            fill_fingerprint="fp1",
            strength="strong",
        ),
        MarketCountFill(
            trade_ts=now - timedelta(minutes=30),
            proxy_wallet="c",
            notional_usdc=Decimal("50"),
            fill_fingerprint="fp2",
            strength="strong",
        ),
    ]
    result = produce_market_count_useful(
        trade_ts=now, notional_usdc=Decimal("200"), priors=priors
    )
    assert result.values["trades_10m"] == 1  # fp1 once
    assert result.values["trades_1h"] == 2  # fp1 + fp2
    assert result.values["unique_traders_24h"] == 2  # a and c after dedupe
