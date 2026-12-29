"""Focused regression coverage for pipeline evaluation evidence."""

from dataclasses import replace
from datetime import UTC, datetime
from typing import cast

import pytest
from fakeredis import FakeAsyncRedis
from hypothesis import given, settings
from hypothesis import strategies as st
from sqlalchemy.ext.asyncio import AsyncEngine

import polymarket_insider_tracker.pipeline as pipeline_module
from polymarket_insider_tracker.detector.models import RiskAssessment
from polymarket_insider_tracker.detector.scorer import RiskScorer, SignalBundle
from polymarket_insider_tracker.pipeline_components import PipelineComponents
from polymarket_insider_tracker.storage.database import DatabaseManager
from tests.fakes import FailingDetector, FakeEth, Substitutes, make_test_settings, wire_pipeline
from tests.integration._journey_harness import make_sample_trade_event, persisted_assessments


def test_terminal_transition_sets_error_state() -> None:
    # Arrange
    pipeline = pipeline_module.Pipeline(make_test_settings())

    # Act
    pipeline.enter_terminal_state()

    # Assert
    assert pipeline.state is pipeline_module.PipelineState.ERROR


@pytest.mark.parametrize(
    "message", ["Stopping metadata sync...", "Resources cleaned up", "Pipeline stopped"]
)
async def test_stop_reports_lifecycle_progress(
    caplog: pytest.LogCaptureFixture, message: str
) -> None:
    # Arrange
    import logging

    pipeline = await wire_pipeline(make_test_settings(), redis=FakeAsyncRedis(), eth=FakeEth())
    pipeline.enter_terminal_state()

    # Act
    with caplog.at_level(logging.DEBUG, logger=pipeline_module.__name__):
        await pipeline.stop()

    # Assert
    assert message in caplog.messages


async def test_start_reuses_installed_components(monkeypatch: pytest.MonkeyPatch) -> None:
    # Arrange
    from tests.test_pipeline_installed import NoBackgroundServicesPipeline

    settings = make_test_settings(persist_assessments=False)
    source = await wire_pipeline(settings, redis=FakeAsyncRedis(), eth=FakeEth())
    pipeline = NoBackgroundServicesPipeline(settings)
    pipeline.install_components(cast(PipelineComponents, source.components))

    async def unexpected_build(_settings: object, **_kwargs: object) -> PipelineComponents:
        raise RuntimeError("installed components must be reused")

    monkeypatch.setattr(pipeline_module, "build_components", unexpected_build)

    # Act
    await pipeline.start()
    state = pipeline.state
    await pipeline.stop()

    # Assert
    assert state is pipeline_module.PipelineState.RUNNING


async def test_start_records_utc_timestamp() -> None:
    # Arrange
    from tests.test_pipeline_installed import NoBackgroundServicesPipeline

    settings = make_test_settings(persist_assessments=False)
    source = await wire_pipeline(settings, redis=FakeAsyncRedis(), eth=FakeEth())
    pipeline = NoBackgroundServicesPipeline(settings)
    pipeline.install_components(cast(PipelineComponents, source.components))

    # Act
    await pipeline.start()
    timestamp = pipeline.stats.started_at
    await pipeline.stop()

    # Assert
    assert timestamp is not None and timestamp.tzinfo is UTC


async def test_stop_exposes_stopping_state_during_health_shutdown(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Arrange
    from polymarket_insider_tracker.ingestor.health import HealthMonitor

    pipeline = await wire_pipeline(make_test_settings(), redis=FakeAsyncRedis(), eth=FakeEth())
    pipeline.enter_terminal_state()
    states: list[pipeline_module.PipelineState] = []

    async def record_stop(_monitor: HealthMonitor) -> None:
        states.append(pipeline.state)

    monkeypatch.setattr(HealthMonitor, "stop", record_stop)

    # Act
    await pipeline.stop()

    # Assert
    assert states and all(state is pipeline_module.PipelineState.STOPPING for state in states)


async def test_failed_installation_is_rebuilt_on_start(monkeypatch: pytest.MonkeyPatch) -> None:
    # Arrange
    import logging
    from contextlib import suppress

    from polymarket_insider_tracker.ingestor.alert_path_health import AlertPathHealthMonitor
    from tests.test_pipeline_installed import NoBackgroundServicesPipeline

    settings = make_test_settings(persist_assessments=False)
    source = await wire_pipeline(settings, redis=FakeAsyncRedis(), eth=FakeEth())
    components = cast(PipelineComponents, source.components)
    pipeline = NoBackgroundServicesPipeline(settings)
    original_bind = AlertPathHealthMonitor.bind_scorer
    first_attempt = True
    builds: list[int] = []

    def fail_first_bind(
        monitor: AlertPathHealthMonitor, scorer: RiskScorer, logger: logging.Logger
    ) -> None:
        nonlocal first_attempt
        if first_attempt:
            first_attempt = False
            raise RuntimeError("initial bind failed")
        original_bind(monitor, scorer, logger)

    async def build(_settings: object, **_kwargs: object) -> PipelineComponents:
        builds.append(1)
        return components

    monkeypatch.setattr(AlertPathHealthMonitor, "bind_scorer", fail_first_bind)
    monkeypatch.setattr(pipeline_module, "build_components", build)
    with suppress(RuntimeError):
        pipeline.install_components(components)

    # Act
    await pipeline.start()
    await pipeline.stop()

    # Assert
    assert len(builds) == 1


@pytest.mark.parametrize(
    "message", ["Starting pipeline...", "Pipeline started successfully", "Stopping pipeline..."]
)
async def test_lifecycle_reports_start_and_stop(
    caplog: pytest.LogCaptureFixture, message: str
) -> None:
    # Arrange
    import logging

    from tests.test_pipeline_installed import NoBackgroundServicesPipeline

    settings = make_test_settings(persist_assessments=False)
    source = await wire_pipeline(settings, redis=FakeAsyncRedis(), eth=FakeEth())
    pipeline = NoBackgroundServicesPipeline(settings)
    pipeline.install_components(cast(PipelineComponents, source.components))

    # Act
    with caplog.at_level(logging.INFO, logger=pipeline_module.__name__):
        await pipeline.start()
        await pipeline.stop()

    # Assert
    assert message in caplog.messages


async def test_failed_start_reports_exact_error(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    # Arrange
    import logging
    from contextlib import suppress

    pipeline = pipeline_module.Pipeline(make_test_settings())

    async def fail_build(_settings: object, **_kwargs: object) -> PipelineComponents:
        raise RuntimeError("builder unavailable")

    monkeypatch.setattr(pipeline_module, "build_components", fail_build)

    # Act
    with caplog.at_level(logging.ERROR, logger=pipeline_module.__name__), suppress(RuntimeError):
        await pipeline.start()

    # Assert
    assert "Failed to start pipeline: builder unavailable" in caplog.messages


class EvidenceScorer(RiskScorer):
    """Record the evidence passed through the public pipeline scoring boundary."""

    def __init__(self) -> None:
        super().__init__()
        self.bundle: SignalBundle | None = None

    async def assess(self, bundle: SignalBundle) -> RiskAssessment:
        self.bundle = bundle
        return await super().assess(bundle)


@given(
    st.datetimes(
        min_value=datetime(2020, 1, 1), max_value=datetime(2030, 1, 1), timezones=st.just(UTC)
    )
)
@settings(max_examples=20, deadline=None)
async def test_signal_bundle_retains_evidence(evaluated_at: datetime) -> None:
    # Arrange
    scorer = EvidenceScorer()
    trade = make_sample_trade_event()
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(pipeline_module, "system_clock", lambda: evaluated_at)
        pipeline = await wire_pipeline(
            make_test_settings(persist_assessments=False),
            redis=FakeAsyncRedis(),
            eth=FakeEth(transaction_count=0),
        )
        pipeline.install_components(
            replace(cast(PipelineComponents, pipeline.components), risk_scorer=scorer)
        )

        # Act
        await pipeline.process_trade(trade)

    # Assert
    assert (
        scorer.bundle is not None
        and scorer.bundle.evidence is not None
        and scorer.bundle.evidence.evaluated_at == evaluated_at
    )


async def test_detector_failure_records_exception_class(
    fake_redis: FakeAsyncRedis, db_manager: DatabaseManager, async_engine: AsyncEngine
) -> None:
    # Arrange
    import json

    trade = make_sample_trade_event()
    pipeline = await wire_pipeline(
        make_test_settings(),
        redis=fake_redis,
        eth=FakeEth(),
        db_manager=db_manager,
        substitutes=Substitutes(
            fresh_detector=FailingDetector(RuntimeError("unavailable")),
            size_detector=FailingDetector(ValueError("unavailable")),
        ),
    )

    # Act
    await pipeline.process_trade(trade)
    rows = await persisted_assessments(async_engine)
    document = json.loads(rows[0].scoring_config or "{}")

    # Assert
    assert document["detector_failures"][1] == {
        "detector": "size_anomaly",
        "error_class": "ValueError",
        "message": f"size anomaly detection failed for trade {trade.trade_id}: unavailable",
    }


def test_record_processing_error_increments_error_count() -> None:
    # Arrange
    pipeline = pipeline_module.Pipeline(make_test_settings())

    # Act
    pipeline.record_processing_error("trade could not be processed")

    # Assert
    assert pipeline.stats.errors == 1


async def test_redis_health_reports_ping_latency(monkeypatch: pytest.MonkeyPatch) -> None:
    # Arrange
    from types import SimpleNamespace

    pipeline = await wire_pipeline(make_test_settings(), redis=FakeAsyncRedis(), eth=FakeEth())
    readings = iter([10.0, 11.234567])
    monkeypatch.setattr(
        pipeline_module, "time", SimpleNamespace(perf_counter=lambda: next(readings))
    )

    # Act
    components = await pipeline.health_monitor.evaluate_components()

    # Assert
    assert (components["redis"].status, components["redis"].latency_ms) == ("up", 1234.57)


async def test_redis_health_reports_ping_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    # Arrange
    from polymarket_insider_tracker.ingestor.health import ComponentStatus

    async def fail_ping(_redis: object) -> None:
        raise ValueError("simulated ping failure")

    pipeline = await wire_pipeline(make_test_settings(), redis=FakeAsyncRedis(), eth=FakeEth())
    monkeypatch.setattr(pipeline_module, "ping_redis", fail_ping)

    # Act
    components = await pipeline.health_monitor.evaluate_components()

    # Assert
    assert components["redis"] == ComponentStatus(
        status="down", last_error="simulated ping failure"
    )


async def test_database_health_reports_missing_manager() -> None:
    # Arrange
    from polymarket_insider_tracker.ingestor.health import ComponentStatus

    pipeline = pipeline_module.Pipeline(make_test_settings())

    # Act
    components = await pipeline.health_monitor.evaluate_components()

    # Assert
    assert components["database"] == ComponentStatus(
        status="down", last_error="Database manager not initialized"
    )


async def test_database_health_reports_query_latency(
    monkeypatch: pytest.MonkeyPatch, db_manager: DatabaseManager
) -> None:
    # Arrange
    from itertools import cycle
    from types import SimpleNamespace

    pipeline = await wire_pipeline(
        make_test_settings(), redis=FakeAsyncRedis(), eth=FakeEth(), db_manager=db_manager
    )
    # The default 0.09 s probe bound is real time around a real SQLite query, so a loaded host
    # can expire it before the query returns (issue #444). The reported latency uses the
    # injected clock below; inject a probe bound that cannot race the fixture.
    pipeline.health_monitor.set_component_check_timeout(5.0)
    readings = cycle([10.0, 11.234567])
    monkeypatch.setattr(
        pipeline_module, "time", SimpleNamespace(perf_counter=lambda: next(readings))
    )

    # Act
    components = await pipeline.health_monitor.evaluate_components()

    # Assert
    assert (components["database"].status, components["database"].latency_ms) == ("up", 1234.57)


async def test_database_health_reports_query_failure(
    monkeypatch: pytest.MonkeyPatch, db_manager: DatabaseManager
) -> None:
    # Arrange
    from polymarket_insider_tracker.ingestor.health import ComponentStatus

    def fail_session(_manager: DatabaseManager) -> None:
        raise ValueError("simulated database failure")

    pipeline = await wire_pipeline(
        make_test_settings(), redis=FakeAsyncRedis(), eth=FakeEth(), db_manager=db_manager
    )
    monkeypatch.setattr(DatabaseManager, "get_async_session", fail_session)

    # Act
    components = await pipeline.health_monitor.evaluate_components()

    # Assert
    assert components["database"] == ComponentStatus(
        status="down", last_error="simulated database failure"
    )


async def test_ingestion_health_reports_missing_poller() -> None:
    # Arrange
    from polymarket_insider_tracker.ingestor.health import ComponentStatus

    pipeline = pipeline_module.Pipeline(make_test_settings())

    # Act
    components = await pipeline.health_monitor.evaluate_components()

    # Assert
    assert components["ingestion"] == ComponentStatus(
        status="down", last_error="Trade poller not initialized"
    )


async def test_ingestion_health_reads_durable_terminal_reason(
    fake_redis: FakeAsyncRedis, db_manager: DatabaseManager
) -> None:
    # Arrange
    from polymarket_insider_tracker.storage.models import PipelineTerminalErrorModel
    from tests.fakes import FakeV2TradesServer

    async with db_manager.get_async_session() as session:
        session.add(PipelineTerminalErrorModel(reason="durable failure", worker="trade_poller"))
    pipeline = await wire_pipeline(
        make_test_settings(),
        redis=fake_redis,
        eth=FakeEth(),
        db_manager=db_manager,
        trades=FakeV2TradesServer(),
    )
    pipeline.enter_terminal_state()

    # Act
    components = await pipeline.health_monitor.evaluate_components()

    # Assert
    assert components["ingestion"].last_error == "durable failure"


async def test_ingestion_health_reports_stopped_poller() -> None:
    # Arrange
    from polymarket_insider_tracker.ingestor.health import ComponentStatus
    from tests.fakes.trades_v2 import FakeV2TradesServer

    pipeline = await wire_pipeline(
        make_test_settings(), redis=FakeAsyncRedis(), eth=FakeEth(), trades=FakeV2TradesServer()
    )

    # Act
    components = await pipeline.health_monitor.evaluate_components()

    # Assert
    assert components["ingestion"] == ComponentStatus(
        status="down", last_error="Trade poller stopped"
    )


async def test_ingestion_health_reports_failed_poller_reason() -> None:
    # Arrange
    from polymarket_insider_tracker.ingestor.health import ComponentStatus
    from polymarket_insider_tracker.ingestor.trade_poller import IngestionState
    from tests.fakes.ingestion import stubbed_pipeline

    pipeline = await stubbed_pipeline(FakeAsyncRedis(), IngestionState.FAILED, "poll failed")

    # Act
    components = await pipeline.health_monitor.evaluate_components()

    # Assert
    assert components["ingestion"] == ComponentStatus(status="down", last_error="poll failed")


async def test_ingestion_health_records_last_success_time(monkeypatch: pytest.MonkeyPatch) -> None:
    # Arrange
    from polymarket_insider_tracker.ingestor.trade_poller import IngestionState
    from tests.fakes.ingestion import StubPoller

    redis = FakeAsyncRedis()
    poller = StubPoller(redis, IngestionState.RUNNING)
    observed_at = datetime(2020, 1, 2, tzinfo=UTC)
    status = replace(poller.status, last_success_at=observed_at)
    monkeypatch.setattr(StubPoller, "status", property(lambda _self: status))
    pipeline = await wire_pipeline(
        make_test_settings(), redis=redis, eth=FakeEth(), substitutes=Substitutes(poller=poller)
    )

    # Act
    await pipeline.health_monitor.evaluate_components()

    # Assert
    assert pipeline.health_monitor.last_acquisition_time == observed_at.timestamp()


@pytest.mark.parametrize("dry_run", [False, True])
async def test_below_threshold_persists_disposition_and_dry_run(
    dry_run: bool,
    fake_redis: FakeAsyncRedis,
    db_manager: DatabaseManager,
    async_engine: AsyncEngine,
) -> None:
    # Arrange
    pipeline = await wire_pipeline(
        make_test_settings(persist_assessments=True, alert_threshold=0.8, dry_run=dry_run),
        redis=fake_redis,
        eth=FakeEth(),
        db_manager=db_manager,
    )

    # Act
    await pipeline.process_trade(make_sample_trade_event())
    rows = await persisted_assessments(async_engine)

    # Assert
    assert [(row.delivery_disposition, row.dry_run) for row in rows] == [
        ("below_threshold", dry_run)
    ]


async def test_below_threshold_debug_log_includes_trade_and_score(
    fake_redis: FakeAsyncRedis, caplog: pytest.LogCaptureFixture
) -> None:
    # Arrange
    import logging

    trade = make_sample_trade_event()
    pipeline = await wire_pipeline(
        make_test_settings(persist_assessments=False, alert_threshold=0.8),
        redis=fake_redis,
        eth=FakeEth(),
    )

    # Act
    with caplog.at_level(logging.DEBUG, logger=pipeline_module.__name__):
        await pipeline.process_trade(trade)

    # Assert
    assert f"Trade {trade.trade_id} below alert threshold (score=0.12)" in caplog.messages


@pytest.mark.parametrize("dry_run", [False, True])
async def test_detector_failure_skip_persists_dry_run(
    dry_run: bool,
    fake_redis: FakeAsyncRedis,
    db_manager: DatabaseManager,
    async_engine: AsyncEngine,
) -> None:
    # Arrange
    pipeline = await wire_pipeline(
        make_test_settings(dry_run=dry_run),
        redis=fake_redis,
        eth=FakeEth(),
        db_manager=db_manager,
        substitutes=Substitutes(
            fresh_detector=FailingDetector(RuntimeError("unavailable")),
            size_detector=FailingDetector(ValueError("unavailable")),
        ),
    )

    # Act
    await pipeline.process_trade(make_sample_trade_event())
    rows = await persisted_assessments(async_engine)

    # Assert
    assert [(row.delivery_disposition, row.dry_run) for row in rows] == [
        ("detector_failure", dry_run)
    ]


@pytest.mark.parametrize("dry_run", [False, True])
async def test_alert_logs_wallet_and_score(
    dry_run: bool, fake_redis: FakeAsyncRedis, caplog: pytest.LogCaptureFixture
) -> None:
    # Arrange
    import logging

    from tests.fakes import FakeAlertChannel

    trade = make_sample_trade_event()
    pipeline = await wire_pipeline(
        make_test_settings(persist_assessments=False, alert_threshold=0.1, dry_run=dry_run),
        redis=fake_redis,
        eth=FakeEth(),
        channels=[FakeAlertChannel("discord")],
    )
    prefix = "[DRY RUN] Would send alert" if dry_run else "Alert sent successfully"

    # Act
    with caplog.at_level(logging.INFO, logger=pipeline_module.__name__):
        await pipeline.process_trade(trade)

    # Assert
    assert f"{prefix}: wallet={trade.wallet_address[:10]}..., score=0.12" in caplog.messages


@pytest.mark.parametrize("field", ["alerts_sent", "signals_generated"])
async def test_successful_alerts_accumulate_across_wallets(
    fake_redis: FakeAsyncRedis, field: str
) -> None:
    # Arrange
    from tests.fakes import FakeAlertChannel

    trade = make_sample_trade_event()
    second_trade = replace(trade, trade_id="0x" + "d" * 64, wallet_address="0x" + "e" * 40)
    pipeline = await wire_pipeline(
        make_test_settings(persist_assessments=False, alert_threshold=0.1),
        redis=fake_redis,
        eth=FakeEth(),
        channels=[FakeAlertChannel("discord")],
    )

    # Act
    await pipeline.process_trade(trade)
    await pipeline.process_trade(second_trade)

    # Assert
    assert getattr(pipeline.stats, field) == 2


async def test_processed_trade_timestamp_is_utc() -> None:
    # Arrange
    pipeline = pipeline_module.Pipeline(make_test_settings())
    trade = make_sample_trade_event()

    # Act
    await pipeline.process_trade(trade)
    timestamp = pipeline.stats.last_trade_time

    # Assert
    assert timestamp is not None and timestamp.tzinfo is UTC


async def test_no_channel_dispatch_logs_disposition(
    fake_redis: FakeAsyncRedis, caplog: pytest.LogCaptureFixture
) -> None:
    # Arrange
    import logging

    pipeline = await wire_pipeline(
        make_test_settings(persist_assessments=False, alert_threshold=0.1),
        redis=fake_redis,
        eth=FakeEth(),
    )

    # Act
    with caplog.at_level(logging.WARNING, logger=pipeline_module.__name__):
        await pipeline.process_trade(make_sample_trade_event())

    # Assert
    assert "Alert dispatch disposition=no_channels (0/0 succeeded)" in caplog.messages


async def test_no_channel_dispatch_persists_absent_channel_statuses(
    fake_redis: FakeAsyncRedis, db_manager: DatabaseManager, async_engine: AsyncEngine
) -> None:
    # Arrange
    pipeline = await wire_pipeline(
        make_test_settings(persist_assessments=True, alert_threshold=0.1),
        redis=fake_redis,
        eth=FakeEth(),
        db_manager=db_manager,
    )

    # Act
    await pipeline.process_trade(make_sample_trade_event())
    rows = await persisted_assessments(async_engine)

    # Assert
    assert [row.delivery_channels for row in rows] == [None]


async def test_assessment_without_evidence_persists_detector_configuration(
    fake_redis: FakeAsyncRedis, db_manager: DatabaseManager, async_engine: AsyncEngine
) -> None:
    # Arrange
    class EvidenceFreeScorer(RiskScorer):
        async def assess(self, bundle: SignalBundle) -> RiskAssessment:
            return replace(await super().assess(bundle), evidence=None)

    pipeline = await wire_pipeline(
        make_test_settings(persist_assessments=True, alert_threshold=0.1),
        redis=fake_redis,
        eth=FakeEth(),
        db_manager=db_manager,
    )
    components = cast(PipelineComponents, pipeline.components)
    pipeline.install_components(replace(components, risk_scorer=EvidenceFreeScorer()))

    # Act
    await pipeline.process_trade(make_sample_trade_event())
    rows = await persisted_assessments(async_engine)

    # Assert
    assert len(rows) == 1 and rows[0].scoring_config is not None


async def test_failed_pending_assessment_does_not_attempt_delivery_update(
    fake_redis: FakeAsyncRedis, db_manager: DatabaseManager, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Arrange
    from polymarket_insider_tracker.storage.repos import RiskAssessmentDTO, RiskAssessmentRepository

    original_insert = RiskAssessmentRepository.insert
    first_attempt = True

    async def fail_first_insert(
        repository: RiskAssessmentRepository, dto: RiskAssessmentDTO
    ) -> RiskAssessmentDTO:
        nonlocal first_attempt
        if first_attempt:
            first_attempt = False
            raise RuntimeError("initial write failed")
        return await original_insert(repository, dto)

    async def fail_update(
        _repository: RiskAssessmentRepository, *_args: object, **_kwargs: object
    ) -> bool:
        raise RuntimeError("unexpected delivery update")

    monkeypatch.setattr(RiskAssessmentRepository, "insert", fail_first_insert)
    monkeypatch.setattr(RiskAssessmentRepository, "update_delivery", fail_update)
    pipeline = await wire_pipeline(
        make_test_settings(persist_assessments=True, alert_threshold=0.1),
        redis=fake_redis,
        eth=FakeEth(),
        db_manager=db_manager,
    )

    # Act
    await pipeline.process_trade(make_sample_trade_event())

    # Assert
    assert pipeline.stats.errors == 1


async def test_pending_assessment_records_dry_run_before_dispatch(
    fake_redis: FakeAsyncRedis,
    db_manager: DatabaseManager,
    async_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Arrange
    from polymarket_insider_tracker.alerter.dispatcher import AlertDispatcher, DispatchResult
    from polymarket_insider_tracker.alerter.models import FormattedAlert

    original_dispatch = AlertDispatcher.dispatch
    pending_dry_run: list[bool] = []

    async def observe_pending(
        dispatcher: AlertDispatcher,
        alert: FormattedAlert,
        *,
        assessment: RiskAssessment | None = None,
    ) -> DispatchResult:
        rows = await persisted_assessments(async_engine)
        pending_dry_run.extend(row.dry_run for row in rows)
        return await original_dispatch(dispatcher, alert, assessment=assessment)

    monkeypatch.setattr(AlertDispatcher, "dispatch", observe_pending)
    pipeline = await wire_pipeline(
        make_test_settings(persist_assessments=True, alert_threshold=0.1, dry_run=True),
        redis=fake_redis,
        eth=FakeEth(),
        db_manager=db_manager,
    )

    # Act
    await pipeline.process_trade(make_sample_trade_event())

    # Assert
    assert pending_dry_run == [True]


async def test_database_installed_during_delivery_does_not_update_missing_pending_row(
    fake_redis: FakeAsyncRedis, db_manager: DatabaseManager, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Arrange
    from polymarket_insider_tracker.alerter.dispatcher import AlertDispatcher, DispatchResult
    from polymarket_insider_tracker.alerter.models import FormattedAlert
    from polymarket_insider_tracker.storage.repos import RiskAssessmentRepository

    pipeline = await wire_pipeline(
        make_test_settings(persist_assessments=True, alert_threshold=0.1),
        redis=fake_redis,
        eth=FakeEth(),
    )
    components = cast(PipelineComponents, pipeline.components)
    original_dispatch = AlertDispatcher.dispatch

    async def install_database(
        dispatcher: AlertDispatcher,
        alert: FormattedAlert,
        *,
        assessment: RiskAssessment | None = None,
    ) -> DispatchResult:
        pipeline.install_components(replace(components, db_manager=db_manager))
        return await original_dispatch(dispatcher, alert, assessment=assessment)

    async def fail_update(
        _repository: RiskAssessmentRepository, *_args: object, **_kwargs: object
    ) -> bool:
        raise RuntimeError("unexpected delivery update")

    monkeypatch.setattr(AlertDispatcher, "dispatch", install_database)
    monkeypatch.setattr(RiskAssessmentRepository, "update_delivery", fail_update)

    # Act
    await pipeline.process_trade(make_sample_trade_event())

    # Assert
    assert pipeline.stats.errors == 0


def test_database_manager_is_absent_before_installation() -> None:
    # Arrange
    pipeline = pipeline_module.Pipeline(make_test_settings())

    # Act
    manager = pipeline.db_manager

    # Assert
    assert manager is None


async def test_start_passes_callbacks_and_dry_run_to_component_builder(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    # Arrange
    import logging

    from tests.test_pipeline_installed import NoBackgroundServicesPipeline

    settings = make_test_settings(dry_run=True)
    source = await wire_pipeline(settings, redis=FakeAsyncRedis(), eth=FakeEth())
    components = cast(PipelineComponents, source.components)
    observed: dict[str, object] = {}

    async def build(settings_arg: object, **kwargs: object) -> PipelineComponents:
        observed.update(settings=settings_arg, **kwargs)
        return components

    monkeypatch.setattr(pipeline_module, "build_components", build)
    pipeline = NoBackgroundServicesPipeline(settings)

    # Act
    with caplog.at_level(logging.INFO, logger=pipeline_module.__name__):
        await pipeline.start()
        await pipeline.stop()

    # Assert
    assert (observed, "All components initialized" in caplog.messages) == (
        {
            "settings": settings,
            "dry_run": True,
            "on_trade": pipeline.process_trade,
            "on_ingestion_state": pipeline.on_ingestion_state,
        },
        True,
    )


async def test_detector_failure_logs_its_diagnostic(caplog: pytest.LogCaptureFixture) -> None:
    # Arrange
    import logging

    trade = make_sample_trade_event()
    pipeline = await wire_pipeline(
        make_test_settings(persist_assessments=False),
        redis=FakeAsyncRedis(),
        eth=FakeEth(),
        substitutes=Substitutes(fresh_detector=FailingDetector(RuntimeError("unavailable"))),
    )

    # Act
    with caplog.at_level(logging.WARNING, logger=pipeline_module.__name__):
        await pipeline.process_trade(trade)

    # Assert
    message = f"fresh wallet detection failed for trade {trade.trade_id}: unavailable"
    assert [
        (record.msg, record.args) for record in caplog.records if record.getMessage() == message
    ] == [("%s", (message,))]


async def test_install_binds_scorer_to_alert_path_health() -> None:
    # Arrange
    from decimal import Decimal

    from polymarket_insider_tracker.ingestor.alert_path_health import AlertPathHealthMonitor

    settings = make_test_settings(alert_threshold=0.8)
    source = await wire_pipeline(settings, redis=FakeAsyncRedis(), eth=FakeEth())
    components = replace(
        cast(PipelineComponents, source.components), risk_scorer=RiskScorer(alert_threshold=0.3)
    )
    pipeline = pipeline_module.Pipeline(settings)

    # Act
    pipeline.install_components(components)
    monitor = cast(AlertPathHealthMonitor, pipeline.health_monitor)

    # Assert
    assert monitor.alert_path.threshold == Decimal("0.300")


async def test_start_passes_configured_address_to_health_server(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Arrange
    from polymarket_insider_tracker.ingestor.health import HealthMonitor

    settings = make_test_settings(health_port=12345).model_copy(update={"health_host": "127.0.0.2"})
    pipeline = await wire_pipeline(settings, redis=FakeAsyncRedis(), eth=FakeEth())
    addresses: list[tuple[str, int]] = []

    async def record_server(
        _monitor: HealthMonitor, port: int = 8080, host: str = "0.0.0.0"
    ) -> None:
        addresses.append((host, port))

    monkeypatch.setattr(HealthMonitor, "start_http_server", record_server)

    # Act
    await pipeline.start()
    await pipeline.stop()

    # Assert
    assert addresses == [("127.0.0.2", 12345)]


async def test_health_bind_failure_logs_configured_address(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    # Arrange
    import logging
    from contextlib import suppress

    from polymarket_insider_tracker.ingestor.health import HealthMonitor

    settings = make_test_settings(health_port=12345).model_copy(update={"health_host": "127.0.0.2"})
    pipeline = await wire_pipeline(settings, redis=FakeAsyncRedis(), eth=FakeEth())

    async def fail_server(_monitor: HealthMonitor, **_kwargs: object) -> None:
        raise OSError("bind failed")

    monkeypatch.setattr(HealthMonitor, "start_http_server", fail_server)

    # Act
    with caplog.at_level(logging.ERROR, logger=pipeline_module.__name__), suppress(OSError):
        await pipeline.start()

    # Assert
    assert (
        "Failed to bind health server on port 12345, host 127.0.0.2: bind failed" in caplog.messages
    )


async def test_metadata_failure_is_recorded_and_logged(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    # Arrange
    import asyncio
    import logging

    from polymarket_insider_tracker.ingestor.health import HealthMonitor
    from polymarket_insider_tracker.ingestor.metadata_sync import MarketMetadataSync

    failed = asyncio.Event()

    async def fail_sync(_sync: MarketMetadataSync) -> None:
        failed.set()
        raise ValueError("metadata unavailable")

    async def skip_server(_monitor: HealthMonitor, **_kwargs: object) -> None:
        return None

    monkeypatch.setattr(MarketMetadataSync, "start", fail_sync)
    monkeypatch.setattr(HealthMonitor, "start_http_server", skip_server)
    pipeline = await wire_pipeline(make_test_settings(), redis=FakeAsyncRedis(), eth=FakeEth())
    pipeline.record_processing_error("earlier error")

    # Act
    with caplog.at_level(logging.ERROR, logger=pipeline_module.__name__):
        await pipeline.start()
        await asyncio.wait_for(failed.wait(), timeout=1)
        await pipeline.stop()

    # Assert
    errors = [record.getMessage() for record in caplog.records if record.levelno == logging.ERROR]
    assert (pipeline.stats.errors, pipeline.stats.last_error, errors) == (
        2,
        "metadata unavailable",
        ["Metadata sync error: metadata unavailable"],
    )


async def test_stopping_pipeline_logs_metadata_cancellation(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    # Arrange
    import asyncio
    import logging

    from polymarket_insider_tracker.ingestor.health import HealthMonitor
    from polymarket_insider_tracker.ingestor.metadata_sync import MarketMetadataSync

    started = asyncio.Event()

    async def wait_for_cancellation(_sync: MarketMetadataSync) -> None:
        started.set()
        await asyncio.Event().wait()

    async def skip_server(_monitor: HealthMonitor, **_kwargs: object) -> None:
        return None

    monkeypatch.setattr(MarketMetadataSync, "start", wait_for_cancellation)
    monkeypatch.setattr(HealthMonitor, "start_http_server", skip_server)
    pipeline = await wire_pipeline(make_test_settings(), redis=FakeAsyncRedis(), eth=FakeEth())

    # Act
    with caplog.at_level(logging.DEBUG, logger=pipeline_module.__name__):
        await pipeline.start()
        await asyncio.wait_for(started.wait(), timeout=1)
        await pipeline.stop()

    # Assert
    assert "Metadata sync task cancelled" in caplog.messages


async def test_restart_rebuilds_owned_components(monkeypatch: pytest.MonkeyPatch) -> None:
    # Arrange
    from tests.test_pipeline_installed import NoBackgroundServicesPipeline

    settings = make_test_settings(persist_assessments=False)
    source = await wire_pipeline(settings, redis=FakeAsyncRedis(), eth=FakeEth())
    components = replace(cast(PipelineComponents, source.components), owns_connections=True)
    builds: list[int] = []

    async def build(_settings: object, **_kwargs: object) -> PipelineComponents:
        builds.append(1)
        return components

    monkeypatch.setattr(pipeline_module, "build_components", build)
    pipeline = NoBackgroundServicesPipeline(settings)

    # Act
    await pipeline.start()
    await pipeline.stop()
    await pipeline.start()
    await pipeline.stop()

    # Assert
    assert len(builds) == 2


@pytest.mark.parametrize(
    "message",
    [
        "Starting trade poller...",
        "Starting metadata sync service in the background...",
        "Stopping trade poller...",
        "Trade poller error: poller unavailable",
    ],
)
async def test_trade_poller_failure_logs_diagnostic(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture, message: str
) -> None:
    # Arrange
    import asyncio
    import logging

    from polymarket_insider_tracker.ingestor.health import HealthMonitor
    from polymarket_insider_tracker.ingestor.trade_poller import TradePoller
    from tests.fakes import FakeV2TradesServer

    failed = asyncio.Event()

    async def fail_poller(_poller: TradePoller) -> None:
        failed.set()
        raise ValueError("poller unavailable")

    async def skip_server(_monitor: HealthMonitor, **_kwargs: object) -> None:
        return None

    monkeypatch.setattr(TradePoller, "start", fail_poller)
    monkeypatch.setattr(HealthMonitor, "start_http_server", skip_server)
    pipeline = await wire_pipeline(
        make_test_settings(), redis=FakeAsyncRedis(), eth=FakeEth(), trades=FakeV2TradesServer()
    )

    # Act
    with caplog.at_level(logging.DEBUG, logger=pipeline_module.__name__):
        await pipeline.start()
        await asyncio.wait_for(failed.wait(), timeout=1)
        await pipeline.stop()

    # Assert
    assert message in caplog.messages


async def test_crashed_trade_poller_persists_worker_identity(
    monkeypatch: pytest.MonkeyPatch, db_manager: DatabaseManager, async_engine: AsyncEngine
) -> None:
    # Arrange
    import asyncio

    from sqlalchemy import select
    from sqlalchemy.ext.asyncio import async_sessionmaker

    from polymarket_insider_tracker.ingestor.health import HealthMonitor
    from polymarket_insider_tracker.ingestor.trade_poller import TradePoller
    from polymarket_insider_tracker.storage.models import PipelineTerminalErrorModel
    from tests.fakes import FakeV2TradesServer

    failed = asyncio.Event()

    async def fail_poller(_poller: TradePoller) -> None:
        failed.set()
        raise ValueError("poller unavailable")

    async def skip_server(_monitor: HealthMonitor, **_kwargs: object) -> None:
        return None

    monkeypatch.setattr(TradePoller, "start", fail_poller)
    monkeypatch.setattr(HealthMonitor, "start_http_server", skip_server)
    pipeline = await wire_pipeline(
        make_test_settings(),
        redis=FakeAsyncRedis(),
        eth=FakeEth(),
        trades=FakeV2TradesServer(),
        db_manager=db_manager,
    )

    # Act
    await pipeline.start()
    try:
        await asyncio.wait_for(failed.wait(), timeout=1)
        await asyncio.gather(*pipeline.terminal_writes)
        async with async_sessionmaker(bind=async_engine)() as session:
            rows = list((await session.execute(select(PipelineTerminalErrorModel))).scalars())
        workers = [row.worker for row in rows]
    finally:
        await pipeline.stop()

    # Assert
    assert workers == ["trade_poller"]


async def test_stopping_pipeline_logs_trade_poller_cancellation(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    # Arrange
    import asyncio
    import logging

    from polymarket_insider_tracker.ingestor.health import HealthMonitor
    from polymarket_insider_tracker.ingestor.trade_poller import TradePoller
    from tests.fakes import FakeV2TradesServer

    started = asyncio.Event()

    async def wait_for_cancellation(_poller: TradePoller) -> None:
        started.set()
        await asyncio.Event().wait()

    async def skip_server(_monitor: HealthMonitor, **_kwargs: object) -> None:
        return None

    monkeypatch.setattr(TradePoller, "start", wait_for_cancellation)
    monkeypatch.setattr(HealthMonitor, "start_http_server", skip_server)
    pipeline = await wire_pipeline(
        make_test_settings(), redis=FakeAsyncRedis(), eth=FakeEth(), trades=FakeV2TradesServer()
    )

    # Act
    with caplog.at_level(logging.DEBUG, logger=pipeline_module.__name__):
        await pipeline.start()
        await asyncio.wait_for(started.wait(), timeout=1)
        await pipeline.stop()

    # Assert
    assert "Trade poller task cancelled" in caplog.messages


async def test_stop_reports_failed_terminal_write() -> None:
    # Arrange
    import asyncio

    from tests.test_pipeline_installed import NoBackgroundServicesPipeline

    settings = make_test_settings(persist_assessments=False)
    source = await wire_pipeline(settings, redis=FakeAsyncRedis(), eth=FakeEth())
    pipeline = NoBackgroundServicesPipeline(settings)
    pipeline.install_components(cast(PipelineComponents, source.components))

    async def fail_write() -> None:
        raise RuntimeError("write unavailable")

    await pipeline.start()
    pipeline.terminal_writes.add(asyncio.create_task(fail_write()))

    # Act
    await pipeline.stop()

    # Assert
    assert (pipeline.stats.errors, pipeline.stats.last_error) == (
        1,
        "Failed to persist terminal error: write unavailable",
    )
