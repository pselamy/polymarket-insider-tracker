"""Lifetime Useful hydrate stratification."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest

from polymarket_insider_tracker.ingestor.archive.useful_lifetime import produce_lifetime_useful
from polymarket_insider_tracker.ingestor.archive.useful_market_counts import MarketCountFill


def test_lifetime_fails_closed_without_hydrate_hit() -> None:
    result = produce_lifetime_useful(
        wallet_hydrate_status="partial",
        lifetime_volume_usdc=Decimal("1000"),
        trade_notional=Decimal("100"),
        prior_trade_count=0,
        lifetime_wins=5,
        lifetime_resolved_bets=10,
        lifetime_expected_wins=4.0,
        lifetime_realized_pnl=12.0,
    )
    assert result.values["lifetime_is_first_trade"] is None
    assert result.field_status["lifetime_is_first_trade"] == "gated_hydrate"
    assert result.field_status["share_of_lifetime_volume"] == "gated_hydrate"
    assert result.values["lifetime_skill_pvalue"] is None
    assert result.field_status["lifetime_skill_pvalue"] == "gated_hydrate"
    assert result.values["lifetime_realized_pnl"] is None


def test_lifetime_first_trade_on_hit() -> None:
    result = produce_lifetime_useful(
        wallet_hydrate_status="hit",
        prior_trade_count=0,
        lifetime_volume_usdc=Decimal("0"),
        trade_notional=Decimal("10"),
    )
    assert result.values["lifetime_is_first_trade"] is True
    assert result.field_status["lifetime_is_first_trade"] == "ok"


def test_lifetime_hit_computes_skill_pnl_dormancy() -> None:
    trade_ts = datetime(2026, 12, 18, 12, 0, tzinfo=UTC)
    last_ts = trade_ts - timedelta(days=3)
    result = produce_lifetime_useful(
        wallet_hydrate_status="hit",
        trade_ts=trade_ts,
        lifetime_last_trade_ts=last_ts,
        lifetime_volume_usdc=Decimal("1000"),
        trade_notional=Decimal("100"),
        prior_trade_count=4,
        lifetime_wins=8,
        lifetime_resolved_bets=10,
        lifetime_expected_wins=4.0,
        lifetime_realized_pnl=25.0,
        lifetime_cost_basis=100.0,
    )
    assert result.values["lifetime_dormancy_days"] == 3.0
    assert result.field_status["lifetime_dormancy_days"] == "ok"
    assert result.values["lifetime_realized_pnl"] == 25.0
    assert result.values["lifetime_roi"] == 0.25
    assert result.values["lifetime_skill_pvalue"] is not None
    assert result.values["lifetime_skill_pvalue"] < 0.05
    assert result.field_status["lifetime_skill_pvalue"] == "ok"
    assert result.values["prior_category_win_rate"] is None
    assert result.field_status["prior_category_win_rate"] == "gated_hydrate"


def test_lifetime_archive_median_cadence_round_trip() -> None:
    base = datetime(2026, 12, 18, 12, 0, tzinfo=UTC)
    fills = [
        MarketCountFill(
            trade_ts=base - timedelta(minutes=30),
            proxy_wallet="w1",
            notional_usdc=Decimal("100"),
            fill_fingerprint="a",
            strength="strong",
            side="BUY",
            price=Decimal("0.5"),
        ),
        MarketCountFill(
            trade_ts=base - timedelta(minutes=25),
            proxy_wallet="w1",
            notional_usdc=Decimal("100"),
            fill_fingerprint="b",
            strength="strong",
            side="SELL",
            price=Decimal("0.5"),
        ),
        MarketCountFill(
            trade_ts=base - timedelta(minutes=20),
            proxy_wallet="w1",
            notional_usdc=Decimal("50"),
            fill_fingerprint="c",
            strength="strong",
            side="BUY",
            price=Decimal("0.4"),
        ),
        MarketCountFill(
            trade_ts=base - timedelta(minutes=15),
            proxy_wallet="w1",
            notional_usdc=Decimal("50"),
            fill_fingerprint="d",
            strength="strong",
            side="BUY",
            price=Decimal("0.4"),
        ),
    ]
    result = produce_lifetime_useful(
        wallet_hydrate_status="hit",
        trade_ts=base,
        trade_notional=Decimal("100"),
        archive_wallet_fills=fills,
        prior_trade_count=4,
        lifetime_volume_usdc=Decimal("300"),
    )
    # Median of [100, 100, 50, 50] is 75 → 100/75.
    assert result.values["size_vs_wallet_median"] == pytest.approx(100 / 75)
    assert result.field_status["size_vs_wallet_median"] == "ok"
    assert result.values["bot_cadence_score"] is not None
    assert result.field_status["bot_cadence_score"] == "ok"
    assert result.values["wallet_round_trip_share"] is not None
    assert result.values["wallet_round_trip_share"] > 0
    assert result.field_status["wallet_round_trip_share"] == "ok"
