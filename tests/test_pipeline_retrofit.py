"""Focused regression coverage for pipeline evaluation evidence."""

from datetime import UTC, datetime

from hypothesis import given
from hypothesis import strategies as st

from polymarket_insider_tracker.detector.detector_config import default_detector_config
from polymarket_insider_tracker.detector.evaluation import DetectorError, TradeEvidence
from polymarket_insider_tracker.pipeline import _run_detector, _signal_bundle
from tests.integration._journey_harness import make_sample_trade_event


@given(st.datetimes(timezones=st.just(UTC)))
def test_signal_bundle_retains_evidence(evaluated_at: datetime) -> None:
    # Arrange
    evidence = TradeEvidence(evaluated_at, default_detector_config())
    trade = make_sample_trade_event()

    # Act
    bundle = _signal_bundle(trade, evidence)

    # Assert
    assert bundle.evidence is evidence


async def test_detector_failure_records_exception_class() -> None:
    # Arrange
    trade = make_sample_trade_event()

    async def fail() -> int:
        raise ValueError("unavailable")

    # Act
    _, error = await _run_detector("size_anomaly", trade, fail())

    # Assert
    assert error == DetectorError(
        "size_anomaly",
        "ValueError",
        f"size anomaly detection failed for trade {trade.trade_id}: unavailable",
    )
