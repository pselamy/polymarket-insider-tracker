"""Archive hydrate status and lifetime_is_first_trade rules."""

from __future__ import annotations

from datetime import UTC, datetime

from polymarket_insider_tracker.config import ArchiveSettings
from polymarket_insider_tracker.ingestor.archive.enrichment import ArmContext, BudgetLedger
from polymarket_insider_tracker.ingestor.archive.wallet_hydrate import (
    _apply_heavy_ledger_caps,
    _heavy_pages_configured,
    hydrate_dim_blocks_reuse,
    hydrate_payload_current,
    hydrate_payload_truncated,
    lifetime_is_first_trade_value,
)
from polymarket_insider_tracker.storage.models import ArchiveWalletModel
from tests.ingestor.featured_enrichment_harness import trade_row


def test_lifetime_is_first_trade_only_on_complete_empty() -> None:
    assert lifetime_is_first_trade_value(complete=True, empty_walk=True) is True
    assert lifetime_is_first_trade_value(complete=True, empty_walk=False) is False
    assert lifetime_is_first_trade_value(complete=False, empty_walk=True) is None


def test_hydrate_payload_current_requires_pnl_and_last_trade_keys() -> None:
    legacy = {
        "trade_count": 1,
        "market_count": 1,
        "first_trade_ts": 1,
        "resolved_bets": 0,
        "closed_sort": "timestamp_asc",
    }
    assert hydrate_payload_current(legacy) is False
    current = {
        **legacy,
        "last_trade_ts": 2,
        "lifetime_volume_usdc": 10.0,
        "realized_pnl_sum": 1.0,
        "cost_basis_sum": 5.0,
    }
    assert hydrate_payload_current(current) is True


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
            "last_trade_ts": None,
            "lifetime_volume_usdc": 0.0,
            "realized_pnl_sum": 0.0,
            "cost_basis_sum": 0.0,
            "closed_sort": "timestamp_asc",
        },
    )
    assert hydrate_dim_blocks_reuse(row, can_upgrade=True) is True
    assert hydrate_dim_blocks_reuse(row, can_upgrade=False) is False


def test_hydrate_dim_blocks_reuse_hit_missing_first_trade_clock() -> None:
    row = ArchiveWalletModel(
        proxy_wallet="0x1",
        wallet_hydrate_status="hit",
        lifetime_is_first_trade=True,
        payload={
            "trade_count": 0,
            "market_count": 0,
            "first_trade_ts": None,
            "resolved_bets": 0,
            "last_trade_ts": None,
            "lifetime_volume_usdc": 0.0,
            "realized_pnl_sum": 0.0,
            "cost_basis_sum": 0.0,
            "closed_sort": "timestamp_asc",
            "truncated": False,
        },
    )
    assert hydrate_dim_blocks_reuse(row, can_upgrade=True) is True
    row.payload = {**row.payload, "first_trade_ts": 1}  # type: ignore[arg-type]
    assert hydrate_dim_blocks_reuse(row, can_upgrade=True) is False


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
            "last_trade_ts": None,
            "lifetime_volume_usdc": 0.0,
            "realized_pnl_sum": 0.0,
            "cost_basis_sum": 0.0,
            "closed_sort": "timestamp_asc",
            "truncated": True,
        },
    )
    assert hydrate_dim_blocks_reuse(row, can_upgrade=True) is True
    row.wallet_hydrate_status = "hit"
    row.lifetime_is_first_trade = False
    assert hydrate_dim_blocks_reuse(row, can_upgrade=True) is False


def test_heavy_budget_only_when_configured_and_prior_truncated() -> None:
    archive = ArchiveSettings(
        ARCHIVE_ENRICHMENT_HYDRATE_PAGES=50,
        ARCHIVE_ENRICHMENT_HYDRATE_PAGES_HEAVY=200,
        ARCHIVE_ENRICHMENT_HYDRATE_SECONDS=45,
        ARCHIVE_ENRICHMENT_HYDRATE_SECONDS_HEAVY=120,
    )
    context = ArmContext(
        session=None,  # type: ignore[arg-type]
        trade=trade_row(observation_id="obs-heavy", trade_ts=datetime(2026, 12, 1, tzinfo=UTC)),
        archive=archive,
        ledger=BudgetLedger.from_settings(archive),
    )
    trunc = ArchiveWalletModel(
        proxy_wallet="0xabc",
        known_at=datetime(2026, 12, 1, tzinfo=UTC),
        wallet_hydrate_status="partial",
        lifetime_is_first_trade=None,
        payload={
            "trade_count": 49000,
            "market_count": 1,
            "first_trade_ts": 1,
            "resolved_bets": 0,
            "last_trade_ts": None,
            "lifetime_volume_usdc": 0.0,
            "realized_pnl_sum": 0.0,
            "cost_basis_sum": 0.0,
            "closed_sort": "timestamp_asc",
            "truncated": True,
        },
    )
    assert _heavy_pages_configured(context) is True
    assert hydrate_payload_truncated(trunc.payload) is True
    assert hydrate_payload_truncated(None) is False
    _apply_heavy_ledger_caps(context, heavy=True)
    assert context.ledger.hydrate_pages == 200
    assert context.ledger.hydrate_seconds == 120
