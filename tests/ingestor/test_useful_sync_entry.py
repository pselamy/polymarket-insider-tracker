"""§6 tape sync-entry Useful: similar/exact size + cross-market."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal

from polymarket_insider_tracker.ingestor.archive.useful_market_counts import MarketCountFill
from polymarket_insider_tracker.ingestor.archive.useful_sync_entry import (
    produce_sync_entry_useful,
)


def _fill(
    *,
    minutes_ago: int,
    notional: str,
    side: str = "BUY",
    fp: str = "fp1",
    wallet: str = "w2",
) -> MarketCountFill:
    now = datetime(2026, 12, 18, 12, 0, tzinfo=UTC)
    return MarketCountFill(
        trade_ts=now - timedelta(minutes=minutes_ago),
        proxy_wallet=wallet,
        notional_usdc=Decimal(notional),
        fill_fingerprint=fp,
        strength="strong",
        side=side,
    )


def test_similar_and_exact_size_counts() -> None:
    now = datetime(2026, 12, 18, 12, 0, tzinfo=UTC)
    priors = [
        _fill(minutes_ago=2, notional="100.00", fp="a"),  # exact
        _fill(minutes_ago=3, notional="108.00", fp="b"),  # similar ±10%
        _fill(minutes_ago=4, notional="130.00", fp="c"),  # outside band
        _fill(minutes_ago=4, notional="100.00", fp="a"),  # FP dup ignored
        _fill(minutes_ago=10, notional="100.00", fp="d", side="SELL"),  # other side
    ]
    result = produce_sync_entry_useful(
        trade_ts=now,
        side="BUY",
        notional_usdc=Decimal("100"),
        market_priors=priors,
        subject_event_id="evt1",
        sibling_wallet_fills=(),
    )
    assert result.values["exact_size_count_5m"] == 1
    assert result.values["similar_size_count_5m"] == 2
    assert result.field_status["exact_size_count_5m"] == "ok"
    assert result.values["cross_market_same_event"] is False


def test_cross_market_missing_event_map() -> None:
    now = datetime(2026, 12, 18, 12, 0, tzinfo=UTC)
    result = produce_sync_entry_useful(
        trade_ts=now,
        side="BUY",
        notional_usdc=Decimal("50"),
        market_priors=(),
        subject_event_id=None,
        sibling_wallet_fills=(),
    )
    assert result.values["cross_market_same_event"] is None
    assert result.field_status["cross_market_same_event"] == "event_map_missing"


def test_cross_market_wallet_hit() -> None:
    now = datetime(2026, 12, 18, 12, 0, tzinfo=UTC)
    sibling = MarketCountFill(
        trade_ts=now - timedelta(hours=1),
        proxy_wallet="w1",
        notional_usdc=Decimal("20"),
        fill_fingerprint="sib",
        side="BUY",
    )
    result = produce_sync_entry_useful(
        trade_ts=now,
        side="BUY",
        notional_usdc=Decimal("50"),
        market_priors=(),
        subject_event_id="evt1",
        sibling_wallet_fills=[sibling],
    )
    assert result.values["cross_market_same_event"] is True
    assert result.field_status["cross_market_same_event"] == "ok"


def test_cross_market_prefers_precomputed_hit() -> None:
    now = datetime(2026, 12, 18, 12, 0, tzinfo=UTC)
    result = produce_sync_entry_useful(
        trade_ts=now,
        side="BUY",
        notional_usdc=Decimal("50"),
        market_priors=(),
        subject_event_id="evt1",
        sibling_wallet_fills=(),
        cross_market_same_event=True,
    )
    assert result.values["cross_market_same_event"] is True


def test_cross_market_precomputed_false_without_sibling_list() -> None:
    now = datetime(2026, 12, 18, 12, 0, tzinfo=UTC)
    result = produce_sync_entry_useful(
        trade_ts=now,
        side="BUY",
        notional_usdc=Decimal("50"),
        market_priors=(),
        subject_event_id="evt1",
        cross_market_same_event=False,
    )
    assert result.values["cross_market_same_event"] is False
