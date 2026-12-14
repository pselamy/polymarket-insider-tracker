"""Lifetime hydrate status and lifetime_is_first_trade rules."""

from __future__ import annotations

from polymarket_insider_tracker.ingestor.archive.wallet_hydrate import (
    hydrate_dim_blocks_reuse,
    lifetime_is_first_trade_value,
)
from polymarket_insider_tracker.storage.models import ArchiveWalletModel


def test_lifetime_is_first_trade_only_on_complete_empty() -> None:
    assert lifetime_is_first_trade_value(complete=True, empty_walk=True) is True
    assert lifetime_is_first_trade_value(complete=True, empty_walk=False) is False
    assert lifetime_is_first_trade_value(complete=False, empty_walk=True) is None


def test_hydrate_dim_blocks_reuse_hit_missing_first_trade() -> None:
    row = ArchiveWalletModel(
        proxy_wallet="0x1",
        wallet_hydrate_status="hit",
        lifetime_is_first_trade=None,
        payload={
            "trade_count": 1,
            "market_count": 1,
            "first_trade_ts": 1,
            "resolved_bets": 0,
            "closed_sort": "timestamp_asc",
        },
    )
    assert hydrate_dim_blocks_reuse(row, can_upgrade=True) is True
    assert hydrate_dim_blocks_reuse(row, can_upgrade=False) is False


def test_hydrate_dim_blocks_reuse_partial_truncated() -> None:
    row = ArchiveWalletModel(
        proxy_wallet="0x1",
        wallet_hydrate_status="partial",
        lifetime_is_first_trade=None,
        payload={
            "trade_count": 50,
            "market_count": 10,
            "first_trade_ts": 1,
            "resolved_bets": 0,
            "closed_sort": "timestamp_asc",
            "truncated": True,
        },
    )
    assert hydrate_dim_blocks_reuse(row, can_upgrade=True) is True
    row.wallet_hydrate_status = "hit"
    row.lifetime_is_first_trade = False
    assert hydrate_dim_blocks_reuse(row, can_upgrade=True) is False
