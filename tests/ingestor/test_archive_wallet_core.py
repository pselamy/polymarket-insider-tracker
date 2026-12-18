"""Archive-path wallet concentration fixtures."""

from __future__ import annotations

from decimal import Decimal

from polymarket_insider_tracker.ingestor.archive.archive_wallet_core import (
    ArchiveWalletPriorFill,
    produce_archive_wallet_core,
)
from polymarket_insider_tracker.ingestor.archive.core_bias import (
    EXPLAINED_ARCHIVE_PRIORS_ABSENT,
    EXPLAINED_CATEGORY_KEY_MISSING,
    EXPLAINED_EVENT_KEY_MISSING,
    FIELD_OK,
)


def test_event_and_series_concentration() -> None:
    priors = [
        ArchiveWalletPriorFill("e1", "sports", Decimal("10")),
        ArchiveWalletPriorFill("e1", "sports", Decimal("10")),
        ArchiveWalletPriorFill("e2", "politics", Decimal("20")),
    ]
    result = produce_archive_wallet_core(
        subject_event_id="e1",
        subject_series_slug="sports",
        prior_fills=priors,
    )
    assert result.status == "ok"
    assert result.values["event_concentration"] == 0.5
    assert result.values["category_concentration"] == 0.5
    assert result.field_status["category_concentration"] == FIELD_OK


def test_missing_subject_keys_null() -> None:
    result = produce_archive_wallet_core(
        subject_event_id=None,
        subject_series_slug=None,
        prior_fills=[ArchiveWalletPriorFill("e1", "sports", Decimal("10"))],
    )
    assert result.values["event_concentration"] is None
    assert result.values["category_concentration"] is None
    assert result.field_status["event_concentration"] == EXPLAINED_EVENT_KEY_MISSING
    assert result.field_status["category_concentration"] == EXPLAINED_CATEGORY_KEY_MISSING


def test_empty_priors_with_keys_are_explained() -> None:
    result = produce_archive_wallet_core(
        subject_event_id="e1",
        subject_series_slug="sports",
        prior_fills=[],
    )
    assert result.values["event_concentration"] is None
    assert result.values["category_concentration"] is None
    assert result.field_status["event_concentration"] == EXPLAINED_ARCHIVE_PRIORS_ABSENT
    assert result.field_status["category_concentration"] == EXPLAINED_ARCHIVE_PRIORS_ABSENT
