"""Trade arm status must gate which wallet/funding payloads enter Core."""

from __future__ import annotations

from datetime import UTC, datetime

from polymarket_insider_tracker.ingestor.archive.core_bias import (
    EXPLAINED_FUNDING_LOOKUP_MISS,
    EXPLAINED_WALLET_HYDRATE_MISS,
)
from polymarket_insider_tracker.ingestor.archive.core_snapshot_build import (
    _bound_funding_dim,
    _bound_hydrate_dim,
    _funding_arm_binds_payload,
    _hydrate_arm_binds_payload,
    _trade_arm_status,
)
from polymarket_insider_tracker.ingestor.archive.wallet_funding_core import (
    WalletFundingCoreInputs,
    produce_wallet_funding_core,
)
from polymarket_insider_tracker.storage.models import ArchiveWalletModel, ProxyFundingModel


def test_trade_arm_status_prefers_trade_over_dimension() -> None:
    assert _trade_arm_status("miss", "hit") == "miss"
    assert _trade_arm_status(None, "hit") == "hit"
    assert _trade_arm_status("hit", "miss") == "hit"


def test_funding_payload_only_binds_on_hit_or_partial() -> None:
    assert _funding_arm_binds_payload("hit") is True
    assert _funding_arm_binds_payload("partial") is True
    assert _funding_arm_binds_payload("miss") is False
    assert _funding_arm_binds_payload("pending") is False
    assert _funding_arm_binds_payload("not_attempted") is False
    assert _funding_arm_binds_payload(None) is False


def test_hydrate_payload_only_binds_on_hit() -> None:
    assert _hydrate_arm_binds_payload("hit") is True
    assert _hydrate_arm_binds_payload("partial") is False
    assert _hydrate_arm_binds_payload("miss") is False


def test_bound_hydrate_refuses_hit_null_first_trade() -> None:
    wallet = ArchiveWalletModel(
        proxy_wallet="0xabc",
        known_at=datetime(2026, 12, 1, tzinfo=UTC),
        wallet_hydrate_status="hit",
        lifetime_is_first_trade=None,
        payload={"source": "data_api_v2", "trade_count": 1},
    )
    bound, status = _bound_hydrate_dim(wallet, "hit")
    assert bound is None
    assert status == "partial"


def test_bound_funding_drops_protocol_payload() -> None:
    protocol = "0xc417fd8e9661c0d2120b64a04bb3278c17e99db1"
    funding = ProxyFundingModel(
        proxy_wallet="0xabc",
        known_at=datetime(2026, 12, 1, tzinfo=UTC),
        funding_lookup_status="hit",
        funding_source="transfer_logs",
        payload={
            "writer": "transfer_logs",
            "writer_schema": "transfer_logs_v2",
            "first_funder": protocol,
            "last_funder": protocol,
        },
    )
    bound, status = _bound_funding_dim(funding, "hit")
    assert bound is None
    assert status == "hit"


def test_miss_status_without_payload_does_not_emit_funder() -> None:
    """Simulate trade miss after binding dropped a later wallet-level hit payload."""
    result = produce_wallet_funding_core(
        WalletFundingCoreInputs(
            wallet_hydrate_status="partial",
            funding_lookup_status="miss",
            archive_start_at=None,
            funding_payload=None,
            funding_source=None,
            first_funding_exact=None,
        )
    )
    assert result.values["funding_lookup_status"] == "miss"
    assert result.values["funding_source"] is None
    assert result.values["first_funder"] is None
    assert result.values["first_funded_at"] is None
    assert result.values["funding_to_notional_ratio"] is None
    assert result.field_status["funding_source"] == EXPLAINED_FUNDING_LOOKUP_MISS
    assert result.field_status["first_funder"] == EXPLAINED_FUNDING_LOOKUP_MISS
    assert result.field_status["first_funded_at"] == EXPLAINED_FUNDING_LOOKUP_MISS


def test_hit_status_with_payload_still_emits_funder() -> None:
    result = produce_wallet_funding_core(
        WalletFundingCoreInputs(
            wallet_hydrate_status="miss",
            funding_lookup_status="hit",
            archive_start_at=None,
            funding_payload={
                "writer": "transfer_logs",
                "writer_schema": "transfer_logs_v2",
                "first_funder": "0xabc",
                "first_funded_at": "2026-12-01T00:00:00+00:00",
                "last_deposit_usdc": "10",
            },
            funding_source="transfer_logs",
            first_funding_exact=False,
        )
    )
    assert result.values["first_funder"] == "0xabc"
    assert result.values["first_funded_at"] == "2026-12-01T00:00:00+00:00"
    assert result.field_status["lifetime_trades"] == EXPLAINED_WALLET_HYDRATE_MISS
