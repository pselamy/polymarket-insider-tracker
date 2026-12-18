"""§5 wallet-in-market Core producers."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal

from polymarket_insider_tracker.ingestor.archive.core_bias import (
    EXPLAINED_INVENTORY_FLAT,
    FIELD_OK,
)
from polymarket_insider_tracker.ingestor.archive.wallet_in_market_core import (
    WalletInMarketFill,
    WalletInMarketInputs,
    produce_wallet_in_market_core,
)


def _fill(
    *,
    minutes: int,
    obs: str,
    wallet: str = "w1",
    side: str = "BUY",
    price: str = "0.40",
    size: str = "10",
    block: int | None = None,
) -> WalletInMarketFill:
    ts = datetime(2026, 11, 30, 12, tzinfo=UTC) + timedelta(minutes=minutes)
    return WalletInMarketFill(
        trade_ts=ts,
        observation_id=obs,
        proxy_wallet=wallet,
        side=side,
        token_id="tok",
        price=Decimal(price),
        size_shares=Decimal(size),
        block_number=block,
    )


def test_fills_and_avg_entry_and_rank() -> None:
    subject = _fill(minutes=10, obs="obs-2", price="0.50", size="10", block=2)
    earlier = _fill(minutes=0, obs="obs-1", price="0.40", size="10", block=1)
    other = _fill(minutes=5, obs="obs-o", wallet="w2", price="0.45", size="5", block=1)
    result = produce_wallet_in_market_core(
        WalletInMarketInputs(
            subject_wallet="w1",
            subject_token_id="tok",
            subject_side="BUY",
            subject_observation_id="obs-2",
            wallet_fills=[earlier, subject],
            side_first_entries=[earlier, other],
        )
    )
    assert result.status == "ok"
    assert result.values["fills_in_market_so_far"] == 2
    assert result.values["avg_entry_price"] == Decimal("0.450000")
    assert result.values["wallet_entry_rank"] == 1
    assert result.field_status["avg_entry_price"] == FIELD_OK


def test_sell_to_flat_nulls_avg_entry() -> None:
    buy = _fill(minutes=0, obs="b", price="0.40", size="10", block=1)
    sell = _fill(minutes=1, obs="s", side="SELL", price="0.50", size="10", block=2)
    result = produce_wallet_in_market_core(
        WalletInMarketInputs(
            subject_wallet="w1",
            subject_token_id="tok",
            subject_side="SELL",
            subject_observation_id="s",
            wallet_fills=[buy, sell],
            side_first_entries=[sell],
        )
    )
    assert result.values["fills_in_market_so_far"] == 2
    assert result.values["avg_entry_price"] is None
    assert result.field_status["avg_entry_price"] == EXPLAINED_INVENTORY_FLAT
