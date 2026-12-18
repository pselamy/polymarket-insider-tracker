"""Cross-wallet / funding-cluster Useful — fail closed without exact funding / identity."""

from __future__ import annotations

from typing import Any

from polymarket_insider_tracker.ingestor.archive.core_bias import FIELD_OK
from polymarket_insider_tracker.ingestor.archive.core_producers import ProducerResult
from polymarket_insider_tracker.ingestor.archive.useful_readiness import (
    useful_funding_cluster_ready,
    useful_identity_ready,
)

__all__ = ["produce_funding_cluster_useful"]


def produce_funding_cluster_useful(
    *,
    exact_external_funder: bool,
    protocol_only_inbound: bool,
    owner_address: str | None,
    counterparty_wallets: list[str] | None = None,
    first_funding_token: str | None = None,
    co_trading_score: float | None = None,
) -> ProducerResult:
    """Cluster Useful fields with fail-closed readiness codes."""
    fund_gate = useful_funding_cluster_ready(
        exact_external_funder=exact_external_funder,
        protocol_only_inbound=protocol_only_inbound,
    )
    id_gate = useful_identity_ready(owner_address=owner_address)
    fund_status = FIELD_OK if fund_gate.ready else "gated_funding_cluster"
    id_status = FIELD_OK if id_gate.ready else "gated_identity"
    co_value, co_status = _co_trading_field(fund_gate.ready, co_trading_score)
    token_value, token_status = _funding_token_field(fund_gate.ready, first_funding_token)
    values: dict[str, Any] = {
        "counterparty_wallets": counterparty_wallets,
        "first_funding_token": token_value,
        # Cluster volume share stays null until funding-cohort formula ships.
        "wallet_self_cluster_share": None,
        "co_trading_score": co_value,
        "same_owner_signer": owner_address if id_gate.ready else None,
    }
    field_status = {
        "counterparty_wallets": fund_status,
        "first_funding_token": token_status,
        "wallet_self_cluster_share": "gated_funding_cluster",
        "co_trading_score": co_status,
        "same_owner_signer": id_status,
    }
    return ProducerResult(status="gated", values=values, field_status=field_status)


def _funding_token_field(fund_ready: bool, token: str | None) -> tuple[str | None, str]:
    """Never ok+null when funding clears without a token label."""
    if not fund_ready:
        return None, "gated_funding_cluster"
    if token is None or token == "":
        return None, "funding_token_missing"
    return token, FIELD_OK


def _co_trading_field(fund_ready: bool, score: float | None) -> tuple[float | None, str]:
    """Persist tape score under funding gate; never ok+null when funding clears."""
    if not fund_ready:
        return score, "gated_funding_cluster"
    if score is None:
        return None, "cotrade_inputs_missing"
    return score, FIELD_OK
