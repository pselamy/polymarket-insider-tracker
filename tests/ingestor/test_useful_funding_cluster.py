"""Funding-cluster / identity Useful fail-closed."""

from __future__ import annotations

from polymarket_insider_tracker.ingestor.archive.useful_funding_cluster import (
    produce_funding_cluster_useful,
)


def test_no_exact_funder_gates_cluster_but_persists_tape_counterparties() -> None:
    result = produce_funding_cluster_useful(
        exact_external_funder=False,
        protocol_only_inbound=True,
        owner_address=None,
        counterparty_wallets=["0xpeer"],
        first_funding_token="USDC",
        co_trading_score=0.4,
    )
    assert result.values["counterparty_wallets"] == ["0xpeer"]
    assert result.values["first_funding_token"] is None
    assert result.field_status["counterparty_wallets"] == "gated_funding_cluster"
    assert result.field_status["first_funding_token"] == "gated_funding_cluster"
    assert result.field_status["same_owner_signer"] == "gated_identity"
    # Persist-under-gate for tape co-trade score.
    assert result.values["co_trading_score"] == 0.4
    assert result.field_status["co_trading_score"] == "gated_funding_cluster"


def test_exact_funder_and_owner_ready() -> None:
    result = produce_funding_cluster_useful(
        exact_external_funder=True,
        protocol_only_inbound=False,
        owner_address="0xowner",
        counterparty_wallets=["0xpeer"],
        first_funding_token="USDC.e",
        co_trading_score=0.25,
    )
    assert result.values["counterparty_wallets"] == ["0xpeer"]
    assert result.field_status["counterparty_wallets"] == "ok"
    assert result.values["first_funding_token"] == "USDC.e"
    assert result.field_status["first_funding_token"] == "ok"
    assert result.values["same_owner_signer"] == "0xowner"
    assert result.field_status["same_owner_signer"] == "ok"
    assert result.values["co_trading_score"] == 0.25
    assert result.field_status["co_trading_score"] == "ok"
    # Unshipped self-cluster share must not flip to ok+null when funding is ready.
    assert result.values["wallet_self_cluster_share"] is None
    assert result.field_status["wallet_self_cluster_share"] == "gated_funding_cluster"


def test_exact_funder_without_cotrade_inputs_is_honest_null() -> None:
    result = produce_funding_cluster_useful(
        exact_external_funder=True,
        protocol_only_inbound=False,
        owner_address="0xowner",
        co_trading_score=None,
    )
    assert result.values["co_trading_score"] is None
    assert result.field_status["co_trading_score"] == "cotrade_inputs_missing"


def test_exact_funder_without_token_is_honest_null() -> None:
    result = produce_funding_cluster_useful(
        exact_external_funder=True,
        protocol_only_inbound=False,
        owner_address="0xowner",
        first_funding_token=None,
        co_trading_score=0.1,
    )
    assert result.values["first_funding_token"] is None
    assert result.field_status["first_funding_token"] == "funding_token_missing"
    assert result.field_status["counterparty_wallets"] == "ok"
    assert result.field_status["co_trading_score"] == "ok"
