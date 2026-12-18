"""Tape co-trading score."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal

from polymarket_insider_tracker.ingestor.archive.useful_cotrade_metrics import (
    co_trading_score_v1,
)
from polymarket_insider_tracker.ingestor.archive.useful_market_counts import MarketCountFill


def test_co_trading_score_peer_share() -> None:
    trade_ts = datetime(2026, 12, 18, 12, 0, tzinfo=UTC)
    priors = [
        MarketCountFill(
            trade_ts=trade_ts - timedelta(minutes=5),
            proxy_wallet="peer1",
            notional_usdc=Decimal("10"),
            fill_fingerprint="a",
            strength="strong",
            side="BUY",
        ),
        MarketCountFill(
            trade_ts=trade_ts - timedelta(hours=2),
            proxy_wallet="peer2",
            notional_usdc=Decimal("10"),
            fill_fingerprint="b",
            strength="strong",
            side="BUY",
        ),
        MarketCountFill(
            trade_ts=trade_ts - timedelta(hours=3),
            proxy_wallet="subject",
            notional_usdc=Decimal("10"),
            fill_fingerprint="c",
            strength="strong",
            side="BUY",
        ),
    ]
    score = co_trading_score_v1(trade_ts=trade_ts, proxy_wallet="subject", market_priors=priors)
    assert score == 0.5
