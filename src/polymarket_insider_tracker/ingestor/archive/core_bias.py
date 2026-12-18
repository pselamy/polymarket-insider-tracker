"""Closed bias / honesty reason codes for Core field materialization.

Every Core field on ``trade_features.payload["core"]`` MUST carry a
``field_status`` entry. ``ok`` means definitionally complete (value present, or
a contract-allowed sparse null). Any other code names the bias or incompleteness
source so analysis can gate or stratify without guessing from the value alone.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from polymarket_insider_tracker.ingestor.archive.core_producers import ProducerResult

__all__ = [
    "BIAS_BUY_SIDE_EXPOSURE_PROXY",
    "BIAS_PRIOR_PRINTS_LIMIT",
    "BIAS_REGIME_UNMAPPED",
    "BIAS_SIBLING_PRICES_MISSING",
    "BIAS_WASH_DENOMINATOR",
    "CORE_BIAS_REASONS",
    "CORE_EXPLAINED_REASONS",
    "CORE_FIELD_REASONS",
    "EXPLAINED_ARCHIVE_PRIORS_ABSENT",
    "EXPLAINED_BURST_NOT_FORMED",
    "EXPLAINED_CATEGORY_KEY_MISSING",
    "EXPLAINED_EVENT_KEY_MISSING",
    "EXPLAINED_EXACT_FUNDING_REQUIRED",
    "EXPLAINED_FUNDING_HIT_NO_EVIDENCE",
    "EXPLAINED_FUNDING_CLOCK_MISSING",
    "EXPLAINED_INEXACT_FUNDING_CLOCK",
    "EXPLAINED_FUNDING_LOOKUP_FAILED",
    "EXPLAINED_FUNDING_LOOKUP_MISS",
    "EXPLAINED_FUNDING_LOOKUP_PARTIAL",
    "EXPLAINED_FUNDING_LOOKUP_PENDING",
    "EXPLAINED_FUNDING_LOOKUP_SKIPPED_BUDGET",
    "EXPLAINED_FUNDING_PROTOCOL_ONLY",
    "EXPLAINED_FUNDING_ROUTE_NOT_PRODUCED",
    "EXPLAINED_IDENTITY_NOT_PRODUCED",
    "EXPLAINED_INVENTORY_FLAT",
    "EXPLAINED_PRIOR_PRINT_ABSENT",
    "EXPLAINED_VOLUME_WINDOW_EMPTY",
    "EXPLAINED_WALLET_HYDRATE_FAILED",
    "EXPLAINED_WALLET_HYDRATE_MISS",
    "EXPLAINED_WALLET_HYDRATE_PARTIAL",
    "EXPLAINED_WALLET_HYDRATE_PENDING",
    "EXPLAINED_WALLET_HYDRATE_SKIPPED_BUDGET",
    "FIELD_OK",
    "STATUS_DEGRADED",
    "combine_producer_results",
    "core_status_from_fields",
    "is_bias_reason",
]

FIELD_OK = "ok"
STATUS_DEGRADED = "degraded"

BIAS_PRIOR_PRINTS_LIMIT = "prior_prints_limit"
BIAS_BUY_SIDE_EXPOSURE_PROXY = "buy_side_exposure_proxy"
BIAS_WASH_DENOMINATOR = "rejected_wash_denominator"
BIAS_REGIME_UNMAPPED = "regime_unmapped"
BIAS_SIBLING_PRICES_MISSING = "sibling_prices_missing"

EXPLAINED_IDENTITY_NOT_PRODUCED = "identity_not_produced"
EXPLAINED_FUNDING_ROUTE_NOT_PRODUCED = "funding_route_not_produced"
EXPLAINED_WALLET_HYDRATE_PARTIAL = "wallet_hydrate_partial"
EXPLAINED_WALLET_HYDRATE_MISS = "wallet_hydrate_miss"
EXPLAINED_WALLET_HYDRATE_FAILED = "wallet_hydrate_failed"
EXPLAINED_WALLET_HYDRATE_PENDING = "wallet_hydrate_pending"
EXPLAINED_WALLET_HYDRATE_SKIPPED_BUDGET = "wallet_hydrate_skipped_budget"
EXPLAINED_FUNDING_LOOKUP_MISS = "funding_lookup_miss"
EXPLAINED_FUNDING_LOOKUP_PARTIAL = "funding_lookup_partial"
EXPLAINED_FUNDING_LOOKUP_FAILED = "funding_lookup_failed"
EXPLAINED_FUNDING_LOOKUP_PENDING = "funding_lookup_pending"
EXPLAINED_FUNDING_LOOKUP_SKIPPED_BUDGET = "funding_lookup_skipped_budget"
EXPLAINED_FUNDING_CLOCK_MISSING = "funding_clock_missing"
EXPLAINED_INEXACT_FUNDING_CLOCK = "inexact_funding_clock"
EXPLAINED_FUNDING_HIT_NO_EVIDENCE = "funding_hit_no_evidence"
EXPLAINED_FUNDING_PROTOCOL_ONLY = "funding_protocol_only"
EXPLAINED_EXACT_FUNDING_REQUIRED = "exact_funding_required"
EXPLAINED_CATEGORY_KEY_MISSING = "category_key_missing"
EXPLAINED_EVENT_KEY_MISSING = "event_key_missing"
EXPLAINED_PRIOR_PRINT_ABSENT = "prior_print_absent"
EXPLAINED_ARCHIVE_PRIORS_ABSENT = "archive_priors_absent"
EXPLAINED_VOLUME_WINDOW_EMPTY = "volume_window_empty"
EXPLAINED_BURST_NOT_FORMED = "burst_not_formed"
EXPLAINED_INVENTORY_FLAT = "inventory_flat"

# Caps / rejects that can change or hide a value → top-level degraded.
CORE_BIAS_REASONS = frozenset(
    {
        BIAS_PRIOR_PRINTS_LIMIT,
        BIAS_WASH_DENOMINATOR,
        BIAS_REGIME_UNMAPPED,
    }
)
# Named nulls that are intentional under the current producer contract.
CORE_EXPLAINED_REASONS = frozenset(
    {
        BIAS_BUY_SIDE_EXPOSURE_PROXY,
        BIAS_SIBLING_PRICES_MISSING,
        EXPLAINED_IDENTITY_NOT_PRODUCED,
        EXPLAINED_FUNDING_ROUTE_NOT_PRODUCED,
        EXPLAINED_WALLET_HYDRATE_PARTIAL,
        EXPLAINED_WALLET_HYDRATE_MISS,
        EXPLAINED_WALLET_HYDRATE_FAILED,
        EXPLAINED_WALLET_HYDRATE_PENDING,
        EXPLAINED_WALLET_HYDRATE_SKIPPED_BUDGET,
        EXPLAINED_FUNDING_LOOKUP_MISS,
        EXPLAINED_FUNDING_LOOKUP_PARTIAL,
        EXPLAINED_FUNDING_LOOKUP_FAILED,
        EXPLAINED_FUNDING_LOOKUP_PENDING,
        EXPLAINED_FUNDING_LOOKUP_SKIPPED_BUDGET,
        EXPLAINED_FUNDING_CLOCK_MISSING,
        EXPLAINED_INEXACT_FUNDING_CLOCK,
        EXPLAINED_FUNDING_HIT_NO_EVIDENCE,
        EXPLAINED_FUNDING_PROTOCOL_ONLY,
        EXPLAINED_EXACT_FUNDING_REQUIRED,
        EXPLAINED_CATEGORY_KEY_MISSING,
        EXPLAINED_EVENT_KEY_MISSING,
        EXPLAINED_PRIOR_PRINT_ABSENT,
        EXPLAINED_ARCHIVE_PRIORS_ABSENT,
        EXPLAINED_VOLUME_WINDOW_EMPTY,
        EXPLAINED_BURST_NOT_FORMED,
        EXPLAINED_INVENTORY_FLAT,
    }
)
CORE_FIELD_REASONS = CORE_BIAS_REASONS | CORE_EXPLAINED_REASONS | frozenset({FIELD_OK})


def is_bias_reason(reason: str) -> bool:
    return reason in CORE_BIAS_REASONS


def core_status_from_fields(field_status: Mapping[str, str], *, base: str = FIELD_OK) -> str:
    """Roll field honesty into producer status; preserve hard rejects."""
    if base.startswith("rejected_"):
        return base
    if any(is_bias_reason(reason) for reason in field_status.values()):
        return STATUS_DEGRADED
    return FIELD_OK if base == FIELD_OK else base


def combine_producer_results(*parts: ProducerResult) -> ProducerResult:
    """Merge Core producer waves: values + field_status + rolled status."""
    values: dict[str, Any] = {}
    field_status: dict[str, str] = {}
    base = FIELD_OK
    for part in parts:
        values.update(part.values)
        field_status.update(part.field_status)
        if part.status.startswith("rejected_") or base == FIELD_OK and part.status != FIELD_OK:
            base = part.status
    status = core_status_from_fields(field_status, base=base)
    return ProducerResult(status=status, values=values, field_status=field_status)
