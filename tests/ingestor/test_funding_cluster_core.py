"""Exact first-funder fanout / low-fanout cluster Core."""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal

from polymarket_insider_tracker.ingestor.archive.funding_cluster_core import (
    LOW_FANOUT_MAX,
    ClusterMarketFill,
    exact_funded_by_prior_winner,
    exact_funder_cluster_values,
    exact_market_cluster_values,
)
from polymarket_insider_tracker.ingestor.archive.wallet_funding_core import (
    WalletFundingCoreInputs,
    produce_wallet_funding_core,
)


def test_inexact_keeps_cluster_null() -> None:
    values = exact_funder_cluster_values(
        first_funding_exact=False,
        first_funder="0xabc",
        subject_wallet="0x1",
        cohort_wallets=["0x2"],
    )
    assert values["funder_fanout"] is None
    assert values["funding_cluster_id"] is None


def test_exact_emits_fanout_and_low_fanout_cluster() -> None:
    values = exact_funder_cluster_values(
        first_funding_exact=True,
        first_funder="0xAbC",
        subject_wallet="0x1",
        cohort_wallets=["0x2", "0x1"],
    )
    assert values["funder_fanout"] == 2
    assert values["wallets_same_first_funder"] == 1
    assert values["funding_cluster_id"] == "funder:0xabc"
    assert values["funding_cluster_size"] == 2


def test_high_fanout_skips_cluster_id() -> None:
    others = [f"0x{i:040x}" for i in range(LOW_FANOUT_MAX + 2)]
    values = exact_funder_cluster_values(
        first_funding_exact=True,
        first_funder="0xabc",
        subject_wallet=others[0],
        cohort_wallets=others,
    )
    assert values["funder_fanout"] == LOW_FANOUT_MAX + 2
    assert values["funding_cluster_id"] is None
    assert values["funding_cluster_size"] is None


def test_producer_wires_exact_cohort() -> None:
    result = produce_wallet_funding_core(
        WalletFundingCoreInputs(
            wallet_hydrate_status="miss",
            funding_lookup_status="hit",
            archive_start_at=None,
            trade_ts=datetime(2026, 12, 1, tzinfo=UTC),
            trade_notional_usdc=Decimal("10"),
            funding_payload={
                "writer": "transfer_logs",
                "writer_schema": "transfer_logs_v2",
                "first_funder": "0xabc",
                "first_funded_at": "2026-11-01T00:00:00+00:00",
            },
            funding_source="transfer_logs",
            first_funding_exact=True,
            subject_wallet="0xsubj",
            exact_funder_cohort=("0xpeer",),
        )
    )
    assert result.values["funder_fanout"] == 2
    assert result.values["wallets_same_first_funder"] == 1
    assert result.values["funding_cluster_id"] == "funder:0xabc"
    assert result.values["cluster_wallets_in_this_market"] is None


def test_market_cluster_null_without_cluster_id() -> None:
    values = exact_market_cluster_values(
        funding_cluster_id=None,
        subject_wallet="0xsubj",
        subject_token_id="tok-yes",
        subject_fingerprint="fp-1",
        fills=(
            ClusterMarketFill(
                proxy_wallet="0xsubj",
                token_id="tok-yes",
                notional_usdc=Decimal("10"),
                fill_fingerprint="fp-1",
            ),
        ),
    )
    assert values["cluster_wallets_in_this_market"] is None
    assert values["cluster_same_side_share"] is None
    assert values["counterparty_in_same_cluster"] is None


def test_market_cluster_fp_once_share_and_counterparty() -> None:
    fills = (
        ClusterMarketFill(
            proxy_wallet="0xsubj",
            token_id="tok-yes",
            notional_usdc=Decimal("10"),
            fill_fingerprint="fp-shared",
        ),
        ClusterMarketFill(
            proxy_wallet="0xpeer",
            token_id="tok-no",
            notional_usdc=Decimal("10"),
            fill_fingerprint="fp-shared",
        ),
        ClusterMarketFill(
            proxy_wallet="0xpeer",
            token_id="tok-yes",
            notional_usdc=Decimal("30"),
            fill_fingerprint="fp-peer",
        ),
    )
    values = exact_market_cluster_values(
        funding_cluster_id="funder:0xabc",
        subject_wallet="0xSubj",
        subject_token_id="tok-yes",
        subject_fingerprint="fp-shared",
        fills=fills,
    )
    assert values["cluster_wallets_in_this_market"] == {
        "wallet_count": 2,
        "notional_usdc": "40",
    }
    assert values["cluster_same_side_share"] == 1.0
    assert values["counterparty_in_same_cluster"] is True


def test_prior_winner_null_when_inexact_or_incomplete() -> None:
    assert (
        exact_funded_by_prior_winner(
            first_funding_exact=False,
            funder_hydrate_status="hit",
            funder_wins=3,
            funder_expected_wins=1.0,
            funder_resolved_bets=4,
        )
        is None
    )
    assert (
        exact_funded_by_prior_winner(
            first_funding_exact=True,
            funder_hydrate_status="partial",
            funder_wins=3,
            funder_expected_wins=1.0,
            funder_resolved_bets=4,
        )
        is None
    )
    assert (
        exact_funded_by_prior_winner(
            first_funding_exact=True,
            funder_hydrate_status="hit",
            funder_wins=2,
            funder_expected_wins=None,
            funder_resolved_bets=2,
        )
        is None
    )


def test_prior_winner_compares_wins_to_expected() -> None:
    assert (
        exact_funded_by_prior_winner(
            first_funding_exact=True,
            funder_hydrate_status="hit",
            funder_wins=3,
            funder_expected_wins=1.2,
            funder_resolved_bets=4,
        )
        is True
    )
    assert (
        exact_funded_by_prior_winner(
            first_funding_exact=True,
            funder_hydrate_status="hit",
            funder_wins=1,
            funder_expected_wins=1.5,
            funder_resolved_bets=3,
        )
        is False
    )


def test_producer_wires_market_cluster_fills() -> None:
    result = produce_wallet_funding_core(
        WalletFundingCoreInputs(
            wallet_hydrate_status="miss",
            funding_lookup_status="hit",
            archive_start_at=None,
            trade_ts=datetime(2026, 12, 1, tzinfo=UTC),
            trade_notional_usdc=Decimal("10"),
            funding_payload={
                "writer": "transfer_logs",
                "writer_schema": "transfer_logs_v2",
                "first_funder": "0xabc",
                "first_funded_at": "2026-11-01T00:00:00+00:00",
            },
            funding_source="transfer_logs",
            first_funding_exact=True,
            subject_wallet="0xsubj",
            subject_token_id="tok-yes",
            subject_fingerprint="fp-1",
            exact_funder_cohort=("0xpeer",),
            cluster_market_fills=(
                ClusterMarketFill(
                    proxy_wallet="0xsubj",
                    token_id="tok-yes",
                    notional_usdc=Decimal("10"),
                    fill_fingerprint="fp-1",
                ),
                ClusterMarketFill(
                    proxy_wallet="0xpeer",
                    token_id="tok-no",
                    notional_usdc=Decimal("40"),
                    fill_fingerprint="fp-2",
                ),
            ),
        )
    )
    assert result.values["funding_cluster_id"] == "funder:0xabc"
    assert result.values["cluster_wallets_in_this_market"] == {
        "wallet_count": 2,
        "notional_usdc": "50",
    }
    assert result.values["cluster_same_side_share"] == 0.2
    assert result.values["counterparty_in_same_cluster"] is False
    assert result.values["funded_by_prior_winner"] is None


def test_producer_wires_prior_winner_from_funder_hydrate() -> None:
    result = produce_wallet_funding_core(
        WalletFundingCoreInputs(
            wallet_hydrate_status="miss",
            funding_lookup_status="hit",
            archive_start_at=None,
            trade_ts=datetime(2026, 12, 1, tzinfo=UTC),
            trade_notional_usdc=Decimal("10"),
            funding_payload={
                "writer": "transfer_logs",
                "writer_schema": "transfer_logs_v2",
                "first_funder": "0xabc",
                "first_funded_at": "2026-11-01T00:00:00+00:00",
            },
            funding_source="transfer_logs",
            first_funding_exact=True,
            subject_wallet="0xsubj",
            funder_hydrate_status="hit",
            funder_hydrate_payload={
                "source": "data_api_v2",
                "resolved_bets": 5,
                "wins": 4,
                "expected_wins": 1.8,
            },
        )
    )
    assert result.values["funded_by_prior_winner"] is True
