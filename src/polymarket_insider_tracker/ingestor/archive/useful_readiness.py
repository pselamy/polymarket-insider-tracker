"""Useful analysis-readiness gates (FR-005–FR-008)."""

from __future__ import annotations

from polymarket_insider_tracker.ingestor.archive.core_readiness import (
    CoreReadinessDecision,
    match_once_aggregate_ready,
)

__all__ = [
    "UsefulReadinessDecision",
    "useful_wash_ready",
    "useful_lambda_overweight_ready",
    "useful_funding_cluster_ready",
    "useful_hydrate_ready",
    "useful_identity_ready",
    "useful_match_once_ready",
    "core_readiness_unchanged_by_useful",
]

UsefulReadinessDecision = CoreReadinessDecision


def useful_wash_ready(*, wash_exclusions_complete: bool) -> UsefulReadinessDecision:
    if not wash_exclusions_complete:
        return UsefulReadinessDecision(False, "gated_wash")
    return UsefulReadinessDecision(True, "ok")


def useful_lambda_overweight_ready(*, signed_flow_kpi_published: bool) -> UsefulReadinessDecision:
    if not signed_flow_kpi_published:
        return UsefulReadinessDecision(False, "gated_lambda")
    return UsefulReadinessDecision(True, "ok")


def useful_funding_cluster_ready(
    *,
    exact_external_funder: bool,
    protocol_only_inbound: bool,
) -> UsefulReadinessDecision:
    if protocol_only_inbound and not exact_external_funder:
        return UsefulReadinessDecision(False, "gated_funding_cluster")
    if not exact_external_funder:
        return UsefulReadinessDecision(False, "gated_funding_cluster")
    return UsefulReadinessDecision(True, "ok")


def useful_hydrate_ready(*, wallet_hydrate_status: str | None) -> UsefulReadinessDecision:
    if wallet_hydrate_status != "hit":
        return UsefulReadinessDecision(False, "gated_hydrate")
    return UsefulReadinessDecision(True, "ok")


def useful_identity_ready(*, owner_address: str | None) -> UsefulReadinessDecision:
    if owner_address is None or owner_address == "":
        return UsefulReadinessDecision(False, "gated_identity")
    return UsefulReadinessDecision(True, "ok")


def useful_match_once_ready(
    *,
    fingerprint_version: str | None,
    locked_version: str,
    strength: str | None,
    sensitivity_only: bool = False,
) -> UsefulReadinessDecision:
    return match_once_aggregate_ready(
        fingerprint_version=fingerprint_version,
        locked_version=locked_version,
        strength=strength,
        sensitivity_only=sensitivity_only,
    )


def core_readiness_unchanged_by_useful(
    *, core_ready_before: bool, core_ready_after: bool
) -> bool:
    """Useful merge must not flip Core readiness."""
    return core_ready_before == core_ready_after
