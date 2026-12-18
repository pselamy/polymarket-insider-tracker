"""Staged Core field producer registry (010). No fake-ok paths."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from typing import Any

from polymarket_insider_tracker.constants import RECEIPT_VALUE_OK
from polymarket_insider_tracker.ingestor.archive.core_readiness import (
    CoreReadinessDecision,
    wallet_funding_core_ready,
    wallet_funding_dualism_ready,
)

__all__ = [
    "CoreHonestyReport",
    "ProducerResult",
    "ProducerSpec",
    "draft_wallet_funding_core",
    "evaluate_core_arm_honesty",
    "get_producer",
    "markets_dependent_core",
    "receipt_dependent_core",
    "register_producer",
    "registered_producers",
    "wallet_funding_core_from_arm_statuses",
]

_INCOMPLETE = frozenset({"pending", "failed", "skipped_budget", "miss", "not_attempted"})


@dataclass(frozen=True)
class ProducerResult:
    status: str
    values: Mapping[str, Any]
    field_status: Mapping[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class ProducerSpec:
    producer_id: str
    field_ids: frozenset[str]
    stage: str
    run: Callable[..., ProducerResult] | None = None


@dataclass(frozen=True)
class CoreHonestyReport:
    """Non-blocking honesty snapshot for one enrichment attempt."""

    statuses: Mapping[str, str]
    receipt_core: ProducerResult
    markets_core: ProducerResult
    wallet_funding: CoreReadinessDecision
    fake_ok_rejected: bool


_REGISTRY: dict[str, ProducerSpec] = {}


def register_producer(spec: ProducerSpec) -> None:
    if spec.producer_id in _REGISTRY:
        raise ValueError(f"duplicate producer_id={spec.producer_id!r}")
    _REGISTRY[spec.producer_id] = spec


def get_producer(producer_id: str) -> ProducerSpec | None:
    return _REGISTRY.get(producer_id)


def registered_producers() -> Mapping[str, ProducerSpec]:
    return dict(_REGISTRY)


def receipt_dependent_core(
    receipt_status: str,
    *,
    log_index: int | None = None,
    block_number: int | None = None,
    onchain_direction: str | None = None,
) -> ProducerResult:
    """Locator Core fields stay empty unless receipt honestly completed."""
    if receipt_status not in RECEIPT_VALUE_OK:
        return ProducerResult(status=receipt_status, values={})
    return ProducerResult(
        status=receipt_status,
        values={
            "log_index": log_index,
            "block_number": block_number,
            "onchain_direction": onchain_direction,
        },
    )


def markets_dependent_core(
    markets_status: str,
    *,
    market_attrs: Mapping[str, Any] | None = None,
) -> ProducerResult:
    """Markets/Gamma Core attrs stay empty on miss/fail/skip."""
    if markets_status not in RECEIPT_VALUE_OK:
        return ProducerResult(status=markets_status, values={})
    attrs = dict(market_attrs) if market_attrs is not None else {}
    return ProducerResult(status=markets_status, values=attrs)


def wallet_funding_core_from_arm_statuses(
    *,
    funding_status: str,
    hydrate_status: str,
    honesty_receipt_present: bool,
    stratified: bool,
) -> CoreReadinessDecision:
    """Funding/hydrate Core stays gated; incomplete arms never unlock readiness."""
    if funding_status in _INCOMPLETE or hydrate_status in _INCOMPLETE:
        return CoreReadinessDecision(False, "arm_incomplete")
    return wallet_funding_core_ready(
        honesty_receipt_present=honesty_receipt_present,
        stratified=stratified,
    )


def evaluate_core_arm_honesty(
    statuses: Mapping[str, str],
    *,
    honesty_receipt_present: bool = False,
    stratified: bool = False,
    log_index: int | None = None,
    block_number: int | None = None,
    onchain_direction: str | None = None,
    market_attrs: Mapping[str, Any] | None = None,
) -> CoreHonestyReport:
    """Map arm statuses to Core reads; reject fake-ok hydrate/funding for Core."""
    receipt = receipt_dependent_core(
        statuses.get("receipt", "not_attempted"),
        log_index=log_index,
        block_number=block_number,
        onchain_direction=onchain_direction,
    )
    markets = markets_dependent_core(
        statuses.get("markets", "not_attempted"),
        market_attrs=market_attrs,
    )
    wallet = wallet_funding_core_from_arm_statuses(
        funding_status=statuses.get("funding", "not_attempted"),
        hydrate_status=statuses.get("hydrate", "not_attempted"),
        honesty_receipt_present=honesty_receipt_present,
        stratified=stratified,
    )
    fake_ok = _fake_ok_without_honesty(statuses, honesty_receipt_present)
    return CoreHonestyReport(
        statuses=dict(statuses),
        receipt_core=receipt,
        markets_core=markets,
        wallet_funding=wallet,
        fake_ok_rejected=fake_ok,
    )


def _fake_ok_without_honesty(
    statuses: Mapping[str, str],
    honesty_receipt_present: bool,
) -> bool:
    """True when funding/hydrate claim ok but Core honesty evidence is missing."""
    if honesty_receipt_present:
        return False
    return statuses.get("funding") == "ok" or statuses.get("hydrate") == "ok"


def draft_wallet_funding_core(
    *,
    draft_values: Mapping[str, Any],
    honesty_receipt_present: bool,
    wallet_hydrate_status: str | None,
    lifetime_path_labeled: bool,
    archive_path_labeled: bool,
) -> tuple[ProducerResult, CoreReadinessDecision]:
    """Draft wallet/funding values never unlock Core readiness without honesty + dualism."""
    readiness = wallet_funding_dualism_ready(
        honesty_receipt_present=honesty_receipt_present,
        wallet_hydrate_status=wallet_hydrate_status,
        lifetime_path_labeled=lifetime_path_labeled,
        archive_path_labeled=archive_path_labeled,
    )
    return ProducerResult(status="draft", values=dict(draft_values)), readiness


register_producer(
    ProducerSpec(
        producer_id="single_trade_core",
        field_ids=frozenset(
            {
                "`bet_outcome_prob`",
                "`payoff_multiple`",
                "`max_profit_usdc`",
                "`size_vs_volume_24h`",
                "`secs_to_deadline`",
            }
        ),
        stage="active",
        run=None,
    )
)

register_producer(
    ProducerSpec(
        producer_id="wallet_funding_core",
        field_ids=frozenset(
            {
                "`owner_address`, `wallet_type`",
                "`wallet_hydrate_status`",
                "`funding_lookup_status`",
                "`lifetime_trades`, `lifetime_markets`",
            }
        ),
        stage="draft_gated",
        run=None,
    )
)

register_producer(
    ProducerSpec(
        producer_id="receipt_locator_core",
        field_ids=frozenset(
            {
                "`log_index`, `block_number`",
                "`onchain_direction`",
                "`receipt_status`",
            }
        ),
        stage="active",
        run=None,
    )
)

register_producer(
    ProducerSpec(
        producer_id="markets_join_core",
        field_ids=frozenset(
            {
                "`title`, `slug`, `event_slug`",
                "`gamma_enrichment_status`",
            }
        ),
        stage="active",
        run=None,
    )
)
