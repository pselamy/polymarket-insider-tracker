"""Archive-path wallet concentration Core (gated; not lifetime hydrate)."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from decimal import Decimal
from typing import Any

from polymarket_insider_tracker.ingestor.archive.core_bias import (
    EXPLAINED_ARCHIVE_PRIORS_ABSENT,
    EXPLAINED_CATEGORY_KEY_MISSING,
    EXPLAINED_EVENT_KEY_MISSING,
    FIELD_OK,
    core_status_from_fields,
)
from polymarket_insider_tracker.ingestor.archive.core_producers import ProducerResult

__all__ = [
    "ArchiveWalletPriorFill",
    "produce_archive_wallet_core",
]


@dataclass(frozen=True)
class ArchiveWalletPriorFill:
    event_id: str | None
    series_slug: str | None
    notional_usdc: Decimal


def produce_archive_wallet_core(
    *,
    subject_event_id: str | None,
    subject_series_slug: str | None,
    prior_fills: Sequence[ArchiveWalletPriorFill],
) -> ProducerResult:
    """Share of archive prior notional in this event / series (pre-trade fills only)."""
    total = sum((row.notional_usdc for row in prior_fills), start=Decimal(0))
    values: dict[str, Any] = {
        "event_concentration": _share(prior_fills, total, key="event_id", match=subject_event_id),
        "category_concentration": _share(
            prior_fills, total, key="series_slug", match=subject_series_slug
        ),
    }
    field_status = {
        "event_concentration": _event_status(subject_event_id, values["event_concentration"]),
        "category_concentration": _category_status(
            subject_series_slug, values["category_concentration"]
        ),
    }
    return ProducerResult(
        status=core_status_from_fields(field_status),
        values=values,
        field_status=field_status,
    )


def _category_status(series_slug: str | None, value: object) -> str:
    if value is not None:
        return FIELD_OK
    if series_slug is None:
        return EXPLAINED_CATEGORY_KEY_MISSING
    return EXPLAINED_ARCHIVE_PRIORS_ABSENT


def _event_status(event_id: str | None, value: object) -> str:
    if value is not None:
        return FIELD_OK
    if event_id is None:
        return EXPLAINED_EVENT_KEY_MISSING
    return EXPLAINED_ARCHIVE_PRIORS_ABSENT


def _share(
    priors: Sequence[ArchiveWalletPriorFill],
    total: Decimal,
    *,
    key: str,
    match: str | None,
) -> float | None:
    if match is None or total <= 0:
        return None
    matched = sum(
        (row.notional_usdc for row in priors if _row_key(row, key) == match),
        start=Decimal(0),
    )
    return float(matched / total)


def _row_key(row: ArchiveWalletPriorFill, key: str) -> str | None:
    return row.event_id if key == "event_id" else row.series_slug
