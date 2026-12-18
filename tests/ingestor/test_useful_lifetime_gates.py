"""Lifetime Useful hydrate stratification."""

from __future__ import annotations

from decimal import Decimal

from polymarket_insider_tracker.ingestor.archive.useful_lifetime import produce_lifetime_useful


def test_lifetime_fails_closed_without_hydrate_hit() -> None:
    result = produce_lifetime_useful(
        wallet_hydrate_status="partial",
        lifetime_volume_usdc=Decimal("1000"),
        trade_notional=Decimal("100"),
        prior_trade_count=0,
    )
    assert result.values["lifetime_is_first_trade"] is None
    assert result.field_status["lifetime_is_first_trade"] == "gated_hydrate"
    assert result.field_status["share_of_lifetime_volume"] == "gated_hydrate"


def test_lifetime_first_trade_on_hit() -> None:
    result = produce_lifetime_useful(
        wallet_hydrate_status="hit",
        prior_trade_count=0,
        lifetime_volume_usdc=Decimal("0"),
        trade_notional=Decimal("10"),
    )
    assert result.values["lifetime_is_first_trade"] is True
    assert result.field_status["lifetime_is_first_trade"] == "ok"
