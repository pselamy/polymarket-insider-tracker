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
    )
    assert result.values["counterparty_wallets"] == ["0xpeer"]
    assert result.values["first_funding_token"] is None
    assert result.field_status["counterparty_wallets"] == "gated_funding_cluster"
    assert result.field_status["first_funding_token"] == "gated_funding_cluster"
    assert result.field_status["same_owner_signer"] == "gated_identity"


def test_exact_funder_and_owner_ready() -> None:
    result = produce_funding_cluster_useful(
        exact_external_funder=True,
        protocol_only_inbound=False,
        owner_address="0xowner",
        counterparty_wallets=["0xpeer"],
        first_funding_token="USDC.e",
    )
    assert result.values["counterparty_wallets"] == ["0xpeer"]
    assert result.field_status["counterparty_wallets"] == "ok"
    assert result.values["same_owner_signer"] == "0xowner"
    assert result.field_status["same_owner_signer"] == "ok"
