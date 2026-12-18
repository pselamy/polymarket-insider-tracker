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
) -> ProducerResult:
    """Cluster Useful fields with fail-closed readiness codes."""
    fund_gate = useful_funding_cluster_ready(
        exact_external_funder=exact_external_funder,
        protocol_only_inbound=protocol_only_inbound,
    )
    id_gate = useful_identity_ready(owner_address=owner_address)
    fund_status = FIELD_OK if fund_gate.ready else "gated_funding_cluster"
    id_status = FIELD_OK if id_gate.ready else "gated_identity"
    cp_status = FIELD_OK if counterparty_wallets else fund_status
    values: dict[str, Any] = {
        # Persist tape counterparties early; cluster scores stay gated without funding.
        "counterparty_wallets": counterparty_wallets,
        "first_funding_token": first_funding_token if fund_gate.ready else None,
        "wallet_self_cluster_share": None,
        "co_trading_score": None,
        "same_owner_signer": owner_address if id_gate.ready else None,
        "similar_size_count_5m": None,
        "similar_size_count_24h": None,
        "similar_size_count_72h": None,
        "exact_size_count_5m": None,
        "exact_size_count_24h": None,
        "exact_size_count_72h": None,
        "cross_market_same_event": None,
    }
    field_status = {
        "counterparty_wallets": cp_status,
        "first_funding_token": fund_status,
        "wallet_self_cluster_share": fund_status,
        "co_trading_score": fund_status,
        "same_owner_signer": id_status,
        "similar_size_count_5m": fund_status,
        "similar_size_count_24h": fund_status,
        "similar_size_count_72h": fund_status,
        "exact_size_count_5m": fund_status,
        "exact_size_count_24h": fund_status,
        "exact_size_count_72h": fund_status,
        "cross_market_same_event": fund_status,
    }
    return ProducerResult(status="gated", values=values, field_status=field_status)
