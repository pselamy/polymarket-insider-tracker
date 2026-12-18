"""Optional featured trade_features snapshots with order-as-of contracts."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

from sqlalchemy.ext.asyncio import AsyncSession

from polymarket_insider_tracker.storage.models import TradeFeaturesModel
from polymarket_insider_tracker.storage.repos import FeaturingEnrichmentRepository

__all__ = [
    "materialize_live_as_of",
    "materialize_fully_enriched",
    "replace_fully_enriched",
    "merge_core_payload",
    "merge_useful_payload",
]


def merge_core_payload(
    base: Mapping[str, Any] | None,
    *,
    core_values: Mapping[str, Any],
    core_status: str,
    field_status: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    """Merge Core wave payload under ``core`` without dropping fingerprint strength.

    ``field_status`` maps each Core field id to ``ok`` or a closed bias/explained
    reason from ``core_bias`` so analysis can see *whether* and *why* a field is
    incomplete without inferring from null alone.
    """
    payload: dict[str, Any] = dict(base) if base is not None else {}
    honesty = {key: str(value) for key, value in (field_status or {}).items()}
    payload["core"] = {
        "status": core_status,
        "fields": {key: _jsonable(value) for key, value in core_values.items()},
        "field_status": honesty,
    }
    return payload


def merge_useful_payload(
    base: Mapping[str, Any] | None,
    *,
    useful_values: Mapping[str, Any],
    useful_status: str,
    field_status: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    """Merge Useful wave payload under ``useful`` without nesting into ``core``.

    Preserves any existing ``core`` (and other) keys on ``base``.
    """
    payload: dict[str, Any] = dict(base) if base is not None else {}
    honesty = {key: str(value) for key, value in (field_status or {}).items()}
    payload["useful"] = {
        "status": useful_status,
        "fields": {key: _jsonable(value) for key, value in useful_values.items()},
        "field_status": honesty,
    }
    return payload


def _jsonable(value: Any) -> Any:
    if isinstance(value, Decimal):
        return str(value)
    return value


async def materialize_live_as_of(
    session: AsyncSession,
    *,
    observation_id: str,
    trade_ts: datetime,
    feature_version: str,
    enrichment_budget_version: str,
    fingerprint_version: str,
    payload: object,
) -> TradeFeaturesModel | None:
    """Insert live_as_of row; refuse in-place overwrite if one already exists."""
    return await FeaturingEnrichmentRepository(session).insert_live_as_of_features(
        observation_id=observation_id,
        trade_ts=trade_ts,
        feature_version=feature_version,
        enrichment_budget_version=enrichment_budget_version,
        fingerprint_version=fingerprint_version,
        payload=payload,
        materialized_at=datetime.now(UTC),
    )


async def materialize_fully_enriched(
    session: AsyncSession,
    *,
    observation_id: str,
    trade_ts: datetime,
    feature_version: str,
    enrichment_budget_version: str,
    fingerprint_version: str,
    payload: object,
) -> TradeFeaturesModel | None:
    """Insert fully_enriched row; refuse in-place overwrite if one already exists."""
    return await FeaturingEnrichmentRepository(session).insert_fully_enriched_features(
        observation_id=observation_id,
        trade_ts=trade_ts,
        feature_version=feature_version,
        enrichment_budget_version=enrichment_budget_version,
        fingerprint_version=fingerprint_version,
        payload=payload,
        materialized_at=datetime.now(UTC),
    )


async def replace_fully_enriched(
    session: AsyncSession,
    *,
    observation_id: str,
    trade_ts: datetime,
    feature_version: str,
    enrichment_budget_version: str,
    fingerprint_version: str,
    payload: object,
) -> TradeFeaturesModel:
    """Insert or rewrite fully_enriched after enrichment upgrades; live_as_of stays frozen."""
    return await FeaturingEnrichmentRepository(session).replace_fully_enriched_features(
        observation_id=observation_id,
        trade_ts=trade_ts,
        feature_version=feature_version,
        enrichment_budget_version=enrichment_budget_version,
        fingerprint_version=fingerprint_version,
        payload=payload,
        materialized_at=datetime.now(UTC),
    )
