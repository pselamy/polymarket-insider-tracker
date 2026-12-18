"""Gated wallet/funding Core producer fixtures."""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal

from polymarket_insider_tracker.ingestor.archive.core_bias import (
    EXPLAINED_EXACT_FUNDING_REQUIRED,
    EXPLAINED_FUNDING_CLOCK_MISSING,
    EXPLAINED_FUNDING_HIT_NO_EVIDENCE,
    EXPLAINED_FUNDING_LOOKUP_MISS,
    EXPLAINED_FUNDING_LOOKUP_PARTIAL,
    EXPLAINED_FUNDING_LOOKUP_PENDING,
    EXPLAINED_FUNDING_PROTOCOL_ONLY,
    EXPLAINED_FUNDING_ROUTE_NOT_PRODUCED,
    EXPLAINED_IDENTITY_NOT_PRODUCED,
    EXPLAINED_WALLET_HYDRATE_PARTIAL,
    EXPLAINED_WALLET_HYDRATE_PENDING,
    FIELD_OK,
)
from polymarket_insider_tracker.ingestor.archive.wallet_funding_core import (
    WalletFundingCoreInputs,
    produce_wallet_funding_core,
)


def test_hit_hydrate_emits_lifetime_fields() -> None:
    trade_ts = datetime(2026, 12, 1, tzinfo=UTC)
    result = produce_wallet_funding_core(
        WalletFundingCoreInputs(
            wallet_hydrate_status="hit",
            funding_lookup_status="hit",
            archive_start_at=datetime(2026, 11, 1, tzinfo=UTC),
            trade_ts=trade_ts,
            hydrate_payload={
                "source": "data_api_v2",
                "trade_count": 3,
                "market_count": 2,
                "first_trade_ts": 1764547200,
                "resolved_bets": 4,
                "wins": 2,
                "expected_wins": 1.5,
                "truncated": False,
            },
            trade_notional_usdc=Decimal("51"),
            funding_payload={
                "writer": "transfer_logs",
                "writer_schema": "transfer_logs_v2",
                "inbound_count": 1,
                "first_funder": "0xabc",
                "first_funded_at": "2025-11-01T00:00:00+00:00",
                "first_funded_tx_hash": "0xdead",
                "last_funder": "0xabc",
                "last_deposit_at": "2025-11-30T00:00:00+00:00",
                "last_deposit_usdc": "25.5",
            },
            funding_source="transfer_logs",
            first_funding_exact=False,
        )
    )
    assert result.status == "ok"
    assert result.values["wallet_history_complete"] is True
    assert result.values["lifetime_trades"] == 3
    assert result.values["lifetime_markets"] == 2
    assert result.values["lifetime_first_trade_ts"] == "2025-12-01T00:00:00+00:00"
    assert result.values["wallet_age_at_trade"] == (trade_ts.timestamp() - 1764547200)
    assert result.values["lifetime_resolved_bets"] == 4
    assert result.values["lifetime_wins"] == 2
    assert result.values["lifetime_expected_wins"] == 1.5
    assert result.values["first_funder"] == "0xabc"
    assert result.values["first_funded_tx_hash"] == "0xdead"
    assert result.values["secs_funding_to_first_bet"] == (
        1764547200 - datetime(2025, 11, 1, tzinfo=UTC).timestamp()
    )
    assert result.values["last_deposit_to_trade_secs"] == (
        trade_ts.timestamp() - datetime(2025, 11, 30, tzinfo=UTC).timestamp()
    )
    assert result.values["funding_to_notional_ratio"] == 2.0
    assert result.values["funding_route"] is None
    assert result.values["funding_cluster_id"] is None
    assert result.values["wallets_same_first_funder"] is None
    assert result.field_status["owner_address"] == EXPLAINED_IDENTITY_NOT_PRODUCED
    assert result.field_status["funding_route"] == EXPLAINED_FUNDING_ROUTE_NOT_PRODUCED
    assert result.field_status["funding_cluster_id"] == EXPLAINED_EXACT_FUNDING_REQUIRED
    assert result.field_status["first_funded_at"] == FIELD_OK


def test_inexact_negative_secs_funding_withheld() -> None:
    """Soak9 hazard: inexact lookback funding after first trade must not emit negatives."""
    from polymarket_insider_tracker.ingestor.archive.core_bias import (
        EXPLAINED_INEXACT_FUNDING_CLOCK,
    )

    result = produce_wallet_funding_core(
        WalletFundingCoreInputs(
            wallet_hydrate_status="hit",
            funding_lookup_status="hit",
            archive_start_at=None,
            trade_ts=datetime(2025, 12, 15, tzinfo=UTC),
            lifetime_is_first_trade=False,
            hydrate_payload={
                "source": "data_api_v2",
                "trade_count": 10,
                "market_count": 2,
                "first_trade_ts": int(datetime(2025, 1, 27, tzinfo=UTC).timestamp()),
                "truncated": False,
            },
            funding_payload={
                "writer": "transfer_logs",
                "writer_schema": "transfer_logs_v2",
                "inbound_count": 1,
                "first_funder": "0xabc",
                "first_funded_at": "2025-12-13T05:33:26+00:00",
                "first_funded_tx_hash": "0xdead",
                "funding_route": "direct",
            },
            funding_source="transfer_logs",
            first_funding_exact=False,
        )
    )
    assert result.values["secs_funding_to_first_bet"] is None
    assert result.field_status["secs_funding_to_first_bet"] == EXPLAINED_INEXACT_FUNDING_CLOCK
    assert result.values["funding_route"] == "direct"
    assert result.field_status["funding_route"] == FIELD_OK


def test_hit_hydrate_with_null_first_trade_is_not_ok() -> None:
    """S-027: hit + null lifetime_is_first_trade must not stamp field_status ok."""
    result = produce_wallet_funding_core(
        WalletFundingCoreInputs(
            wallet_hydrate_status="hit",
            funding_lookup_status="miss",
            archive_start_at=None,
            lifetime_is_first_trade=None,
            hydrate_payload={
                "source": "data_api_v2",
                "trade_count": 2,
                "market_count": 1,
                "truncated": False,
            },
            funding_payload={"writer": "transfer_logs", "inbound_count": 0},
            funding_source="transfer_logs",
        )
    )
    assert result.values["lifetime_is_first_trade"] is None
    assert result.values["lifetime_trades"] == 2
    assert result.field_status["lifetime_is_first_trade"] == EXPLAINED_WALLET_HYDRATE_PARTIAL
    assert result.field_status["lifetime_trades"] == FIELD_OK


def test_partial_hydrate_nulls_lifetime_counts() -> None:
    result = produce_wallet_funding_core(
        WalletFundingCoreInputs(
            wallet_hydrate_status="partial",
            funding_lookup_status="miss",
            archive_start_at=None,
            hydrate_payload={
                "source": "data_api_v2",
                "trade_count": 9000,
                "market_count": 40,
                "first_trade_ts": 1764547200,
                "truncated": True,
            },
            funding_payload={"writer": "transfer_logs", "inbound_count": 0},
            funding_source="transfer_logs",
        )
    )
    assert result.status == "ok"
    assert result.values["lifetime_trades"] is None
    assert result.values["lifetime_markets"] is None
    assert result.values["lifetime_first_trade_ts"] is None
    assert result.field_status["lifetime_trades"] == EXPLAINED_WALLET_HYDRATE_PARTIAL
    assert result.field_status["first_funder"] == EXPLAINED_FUNDING_LOOKUP_MISS
    assert result.field_status["funding_cluster_id"] == EXPLAINED_FUNDING_LOOKUP_MISS


def test_hit_with_block_but_no_clock_is_explained() -> None:
    result = produce_wallet_funding_core(
        WalletFundingCoreInputs(
            wallet_hydrate_status="miss",
            funding_lookup_status="hit",
            archive_start_at=None,
            funding_payload={
                "writer": "transfer_logs",
                "writer_schema": "transfer_logs_v2",
                "first_funder": "0xabc",
                "first_funded_tx_hash": "0xdead",
                "first_funded_block": 98390267,
                "last_funded_block": 98390267,
                "last_funder": "0xabc",
                "last_deposit_usdc": "10",
            },
            funding_source="transfer_logs",
            first_funding_exact=False,
        )
    )
    assert result.values["first_funded_at"] is None
    assert result.field_status["first_funded_at"] == EXPLAINED_FUNDING_CLOCK_MISSING
    assert result.field_status["last_deposit_at"] == EXPLAINED_FUNDING_CLOCK_MISSING
    assert result.field_status["secs_funding_to_first_bet"] == EXPLAINED_FUNDING_CLOCK_MISSING


def test_hit_without_block_or_tx_is_not_ok() -> None:
    result = produce_wallet_funding_core(
        WalletFundingCoreInputs(
            wallet_hydrate_status="miss",
            funding_lookup_status="hit",
            archive_start_at=None,
            funding_payload={
                "writer": "transfer_logs",
                "writer_schema": "transfer_logs_v2",
                "inbound_count": 0,
            },
            funding_source="transfer_logs",
            first_funding_exact=False,
        )
    )
    assert result.values["first_funded_at"] is None
    assert result.values["last_deposit_at"] is None
    assert result.values["first_funder"] is None
    assert result.field_status["first_funded_at"] == EXPLAINED_FUNDING_HIT_NO_EVIDENCE
    assert result.field_status["last_deposit_at"] == EXPLAINED_FUNDING_HIT_NO_EVIDENCE
    assert result.field_status["secs_funding_to_first_bet"] == EXPLAINED_FUNDING_HIT_NO_EVIDENCE
    assert result.field_status["first_funder"] == EXPLAINED_FUNDING_HIT_NO_EVIDENCE
    assert result.field_status["last_funder"] == EXPLAINED_FUNDING_HIT_NO_EVIDENCE
    assert result.field_status["first_funded_tx_hash"] == EXPLAINED_FUNDING_HIT_NO_EVIDENCE
    assert result.field_status["last_deposit_usdc"] == EXPLAINED_FUNDING_HIT_NO_EVIDENCE
    assert result.field_status["funding_to_notional_ratio"] == EXPLAINED_FUNDING_HIT_NO_EVIDENCE
    assert result.field_status["first_funding_exact"] == FIELD_OK


def test_stub_success_stays_draft() -> None:
    result = produce_wallet_funding_core(
        WalletFundingCoreInputs(
            wallet_hydrate_status="hit",
            funding_lookup_status="pending",
            archive_start_at=None,
            hydrate_payload={"source": "data_api_stub"},
            funding_payload={"writer": "transfer_logs_stub"},
        )
    )
    assert result.status == "draft"


def test_pending_arms_still_ok_status() -> None:
    result = produce_wallet_funding_core(
        WalletFundingCoreInputs(
            wallet_hydrate_status="pending",
            funding_lookup_status="pending",
            archive_start_at=None,
            hydrate_payload={"source": "data_api_stub"},
            funding_payload={"writer": "transfer_logs_stub"},
        )
    )
    assert result.status == "ok"
    assert result.values["wallet_hydrate_status"] == "pending"
    assert result.field_status["lifetime_trades"] == EXPLAINED_WALLET_HYDRATE_PENDING
    assert result.field_status["funding_source"] == EXPLAINED_FUNDING_LOOKUP_PENDING
    assert result.field_status["first_funder"] == EXPLAINED_FUNDING_LOOKUP_PENDING


def test_hit_funding_with_null_source_is_hit_no_evidence() -> None:
    result = produce_wallet_funding_core(
        WalletFundingCoreInputs(
            wallet_hydrate_status="miss",
            funding_lookup_status="hit",
            archive_start_at=None,
            funding_payload={"writer": "transfer_logs", "inbound_count": 0},
            funding_source=None,
            first_funding_exact=False,
        )
    )
    assert result.values["funding_source"] is None
    assert result.field_status["funding_source"] == EXPLAINED_FUNDING_HIT_NO_EVIDENCE


def test_partial_funding_maps_to_funding_lookup_partial() -> None:
    result = produce_wallet_funding_core(
        WalletFundingCoreInputs(
            wallet_hydrate_status="miss",
            funding_lookup_status="partial",
            archive_start_at=None,
            funding_payload=None,
            funding_source=None,
            first_funding_exact=None,
        )
    )
    assert result.field_status["funding_source"] == EXPLAINED_FUNDING_LOOKUP_PARTIAL
    assert result.field_status["first_funder"] == EXPLAINED_FUNDING_LOOKUP_PARTIAL
    assert result.field_status["first_funded_at"] == EXPLAINED_FUNDING_LOOKUP_PARTIAL
    assert result.field_status["funding_cluster_id"] == EXPLAINED_FUNDING_LOOKUP_PARTIAL


def test_post_trade_last_deposit_does_not_emit_negative_secs() -> None:
    trade_ts = datetime(2026, 12, 5, 17, 0, 0, tzinfo=UTC)
    result = produce_wallet_funding_core(
        WalletFundingCoreInputs(
            wallet_hydrate_status="miss",
            funding_lookup_status="hit",
            archive_start_at=None,
            trade_ts=trade_ts,
            funding_payload={
                "writer": "transfer_logs",
                "writer_schema": "transfer_logs_v2",
                "last_deposit_at": "2026-12-05T17:13:00+00:00",
            },
            funding_source="transfer_logs",
            first_funding_exact=False,
        )
    )
    assert result.values["last_deposit_to_trade_secs"] is None


def test_protocol_only_capital_kind_explains_external_nulls() -> None:
    """b.v17: protocol-only lookbacks keep first_funder null with funding_protocol_only."""
    protocol = "0xc417fd8e9661c0d2120b64a04bb3278c17e99db1"
    result = produce_wallet_funding_core(
        WalletFundingCoreInputs(
            wallet_hydrate_status="miss",
            funding_lookup_status="miss",
            archive_start_at=None,
            funding_payload={
                "writer": "transfer_logs",
                "writer_schema": "transfer_logs_v3",
                "inbound_count": 0,
                "external_inbound_count": 0,
                "protocol_inbound_count": 1,
                "has_external_inbound": False,
                "has_protocol_inbound": True,
                "funding_capital_kind": "protocol_only",
                "first_protocol_funder": protocol,
                "last_protocol_funder": protocol,
                "exactness_reason": "protocol_only_inbound",
                "creation_in_window": False,
            },
            funding_source="transfer_logs",
            first_funding_exact=None,
        )
    )
    assert result.values["first_funder"] is None
    assert result.values["funding_capital_kind"] == "protocol_only"
    assert result.values["first_protocol_funder"] == protocol
    assert result.values["protocol_inbound_count"] == 1
    assert result.values["funding_exactness_reason"] == "protocol_only_inbound"
    assert result.values["creation_in_window"] is False
    assert result.field_status["first_funder"] == EXPLAINED_FUNDING_PROTOCOL_ONLY
    assert result.field_status["first_funded_at"] == EXPLAINED_FUNDING_PROTOCOL_ONLY
    assert result.field_status["last_deposit_usdc"] == EXPLAINED_FUNDING_PROTOCOL_ONLY
    assert result.field_status["first_funding_usdc"] == EXPLAINED_FUNDING_PROTOCOL_ONLY
    assert result.field_status["funding_capital_kind"] == FIELD_OK
    assert result.field_status["first_protocol_funder"] == FIELD_OK
    assert result.field_status["has_protocol_inbound"] == FIELD_OK
    assert result.field_status["funding_exactness_reason"] == FIELD_OK
    assert result.field_status["creation_in_window"] == FIELD_OK


def test_genesis_meta_and_first_funding_usdc_on_external_hit() -> None:
    """b.v19: exactness sidecar + birth deposit size on external hit."""
    result = produce_wallet_funding_core(
        WalletFundingCoreInputs(
            wallet_hydrate_status="miss",
            funding_lookup_status="hit",
            archive_start_at=None,
            funding_payload={
                "writer": "transfer_logs",
                "writer_schema": "transfer_logs_v3",
                "inbound_count": 1,
                "external_inbound_count": 1,
                "protocol_inbound_count": 0,
                "has_external_inbound": True,
                "has_protocol_inbound": False,
                "funding_capital_kind": "external",
                "first_funder": "0xabc",
                "first_funded_tx_hash": "0xdead",
                "first_funding_usdc": "100.5",
                "last_funder": "0xabc",
                "last_deposit_usdc": "100.5",
                "exactness_reason": "creation_outside_lookback",
                "creation_in_window": False,
            },
            funding_source="transfer_logs",
            first_funding_exact=False,
        )
    )
    assert result.values["first_funding_usdc"] == "100.5"
    assert result.values["funding_exactness_reason"] == "creation_outside_lookback"
    assert result.values["creation_in_window"] is False
    assert result.field_status["first_funding_usdc"] == FIELD_OK
    assert result.field_status["funding_exactness_reason"] == FIELD_OK
    assert result.field_status["creation_in_window"] == FIELD_OK
