"""λ percentile and implied-depth Useful formulas."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal

from polymarket_insider_tracker.ingestor.archive.useful_market_counts import MarketCountFill
from polymarket_insider_tracker.ingestor.archive.useful_signed_flow_metrics import (
    lambda_percentile_v1,
    size_over_implied_depth_v1,
)


def test_size_over_implied_depth_v1() -> None:
    assert size_over_implied_depth_v1(notional_usdc=Decimal("100"), kyle_lambda=0.002) == 20.0
    assert size_over_implied_depth_v1(notional_usdc=Decimal("100"), kyle_lambda=None) is None


def test_lambda_percentile_uses_same_market_history() -> None:
    trade_ts = datetime(2026, 12, 18, 12, 0, tzinfo=UTC)
    priors: list[MarketCountFill] = []
    for hours_ago in range(1, 10):
        ts = trade_ts - timedelta(hours=hours_ago)
        # Net BUY flow + rising price so each hourly window yields a λ.
        priors.append(
            MarketCountFill(
                trade_ts=ts,
                proxy_wallet=f"w{hours_ago}",
                notional_usdc=Decimal("100"),
                fill_fingerprint=f"f{hours_ago}",
                strength="strong",
                side="BUY",
                price=Decimal("0.40") + Decimal(hours_ago) * Decimal("0.01"),
            )
        )
        priors.append(
            MarketCountFill(
                trade_ts=ts + timedelta(minutes=20),
                proxy_wallet=f"x{hours_ago}",
                notional_usdc=Decimal("20"),
                fill_fingerprint=f"g{hours_ago}",
                strength="strong",
                side="BUY",
                price=Decimal("0.41") + Decimal(hours_ago) * Decimal("0.01"),
            )
        )
    pct = lambda_percentile_v1(
        trade_ts=trade_ts,
        trade_price=Decimal("0.55"),
        market_priors=priors,
        subject_lambda=0.001,
    )
    assert pct is not None
    assert 0.0 <= pct <= 1.0
