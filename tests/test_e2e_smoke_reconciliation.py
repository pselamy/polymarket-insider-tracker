"""Offline checks for smoke reconciliation counters."""

import tempfile
from pathlib import Path

import pytest
from hypothesis import given
from hypothesis import strategies as st
from scripts.e2e_smoke.counters import KINDS, Counters
from scripts.e2e_smoke.worker import CountingPipeline, CountingScorer

from polymarket_insider_tracker.detector.models import RiskAssessment
from polymarket_insider_tracker.detector.scorer import SignalBundle
from polymarket_insider_tracker.pipeline import Pipeline
from tests.fakes import make_test_settings
from tests.integration._journey_harness import make_sample_trade_event


class ObservablePipeline(CountingPipeline):
    async def persist(self, assessment: RiskAssessment) -> bool:
        return await self._persist_assessment(assessment)


@given(st.lists(st.sampled_from(KINDS), max_size=30))
def test_event_counts_reconcile(events: list[str]) -> None:
    # Arrange
    with tempfile.TemporaryDirectory() as directory:
        counters = Counters(Path(directory))
        # Act
        for event in events:
            counters.record(event)
        summary = Counters.summary(Path(directory))
    # Assert
    assert summary == {kind: events.count(kind) for kind in KINDS}


@pytest.mark.parametrize("written", [True, False])
async def test_failure_row_counter_requires_successful_write(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, written: bool
) -> None:
    # Arrange
    counters = Counters(tmp_path)
    pipeline = ObservablePipeline(make_test_settings(), counters)
    trade = make_sample_trade_event()
    assessment = RiskAssessment(
        trade, trade.wallet_address, trade.market_id, delivery_disposition="detector_failure"
    )

    async def persist(_self: Pipeline, _assessment: RiskAssessment) -> bool:
        return written

    monkeypatch.setattr(Pipeline, "_persist_assessment", persist)
    # Act
    await pipeline.persist(assessment)
    # Assert
    assert Counters.summary(tmp_path)["detector failure rows persisted"] == int(written)


@pytest.mark.parametrize("threshold", [0.0, 0.8])
async def test_scorer_counts_qualifying_decisions(tmp_path: Path, threshold: float) -> None:
    # Arrange
    counters = Counters(tmp_path)
    scorer = CountingScorer(counters, threshold)
    bundle = SignalBundle(make_sample_trade_event())
    # Act
    result = await scorer.assess(bundle)
    # Assert
    assert Counters.summary(tmp_path)["assessments above threshold"] == int(result.should_alert)


async def test_duplicate_dispatch_is_counted(tmp_path: Path) -> None:
    # Arrange
    from fakeredis import FakeAsyncRedis
    from scripts.e2e_smoke.worker import CountingDispatcher

    from polymarket_insider_tracker.alerter.history import AlertHistory
    from polymarket_insider_tracker.alerter.models import FormattedAlert
    from tests.fakes import FakeAlertChannel

    counters = Counters(tmp_path)
    dispatcher = CountingDispatcher(
        [FakeAlertChannel("capture")], history=AlertHistory(FakeAsyncRedis())
    )
    dispatcher.counters = counters
    alert = FormattedAlert("title", "body", {}, "text", "text")
    # Act
    await dispatcher.dispatch(alert, "wallet", "market")
    await dispatcher.dispatch(alert, "wallet", "market")
    # Assert
    assert Counters.summary(tmp_path)["alerts duplicate"] == 1
