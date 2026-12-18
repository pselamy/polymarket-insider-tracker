"""Admitted-tape wash / signed-flow Useful metrics."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal

from polymarket_insider_tracker.ingestor.archive.useful_market_counts import MarketCountFill
from polymarket_insider_tracker.ingestor.archive.useful_tape_metrics import (
    admitted_volume,
    buy_imbalance,
    convention_kyle_lambda,
    window_fills,
)


def test_buy_imbalance_and_volume() -> None:
    now = datetime(2026, 12, 17, 12, 0, tzinfo=UTC)
    fills = [
        MarketCountFill(
            trade_ts=now - timedelta(minutes=10),
            proxy_wallet="a",
            notional_usdc=Decimal("80"),
            fill_fingerprint="1",
            side="BUY",
            price=Decimal("0.4"),
        ),
        MarketCountFill(
            trade_ts=now - timedelta(minutes=5),
            proxy_wallet="b",
            notional_usdc=Decimal("20"),
            fill_fingerprint="2",
            side="SELL",
            price=Decimal("0.45"),
        ),
    ]
    hour = window_fills(fills, now, timedelta(hours=1))
    assert admitted_volume(hour) == Decimal("100")
    assert buy_imbalance(hour) == 0.6
    lam = convention_kyle_lambda(
        trade_price=Decimal("0.5"),
        prior_price=Decimal("0.4"),
        signed_flow_usdc=Decimal("60"),
    )
    assert lam is not None
    assert abs(lam - (0.1 / 60)) < 1e-9
