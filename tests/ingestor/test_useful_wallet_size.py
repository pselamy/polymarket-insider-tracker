"""Full-archive wallet median helper (no newest-N cap)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest

from polymarket_insider_tracker.ingestor.archive.useful_lifetime import produce_lifetime_useful
from polymarket_insider_tracker.ingestor.archive.useful_lifetime_metrics import (
    BOT_CADENCE_FORMULA_VERSION,
    ROUND_TRIP_FORMULA_VERSION,
)
from polymarket_insider_tracker.ingestor.archive.useful_wallet_size import ratio_to_median


def test_ratio_to_median() -> None:
    assert ratio_to_median(Decimal("100"), Decimal("50")) == pytest.approx(2.0)
    assert ratio_to_median(Decimal("100"), None) is None
    assert ratio_to_median(None, Decimal("50")) is None


def test_lifetime_uses_sql_median_over_fill_list() -> None:
    """Precomputed full-archive median wins over a truncated fill list."""
    base = datetime(2026, 12, 18, 12, 0, tzinfo=UTC)
    # Truncated list median would be 10; full-archive median passed as 100.
    from polymarket_insider_tracker.ingestor.archive.useful_market_counts import MarketCountFill

    thin = [
        MarketCountFill(
            trade_ts=base - timedelta(minutes=i),
            proxy_wallet="w1",
            notional_usdc=Decimal("10"),
            fill_fingerprint=f"f{i}",
            side="BUY",
        )
        for i in range(1, 4)
    ]
    result = produce_lifetime_useful(
        wallet_hydrate_status="hit",
        trade_ts=base,
        trade_notional=Decimal("200"),
        archive_wallet_fills=thin,
        wallet_median_notional=Decimal("100"),
        prior_trade_count=10,
        lifetime_volume_usdc=Decimal("1000"),
    )
    assert result.values["size_vs_wallet_median"] == pytest.approx(2.0)


def test_cadence_round_trip_formula_versions_are_v2() -> None:
    assert BOT_CADENCE_FORMULA_VERSION == "useful.bot_cadence.v2"
    assert ROUND_TRIP_FORMULA_VERSION == "useful.round_trip.v2"
