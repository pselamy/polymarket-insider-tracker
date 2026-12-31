"""Pipeline lifecycle and degraded-dependency edges, driven through the public seams.

Every pipeline here is a real ``Pipeline`` on real components (``wire_pipeline`` installs them
through ``install_components``); only external boundaries are doubles, and failures are injected
at those boundaries or by ``TradePoller`` subclasses that override its public lifecycle.
"""

from __future__ import annotations

import asyncio
import dataclasses
import logging
import socket
import threading
from datetime import UTC, datetime
from typing import cast

import httpx
import pytest
from fakeredis import FakeAsyncRedis, FakeServer
from sqlalchemy.ext.asyncio import AsyncEngine

from polymarket_insider_tracker.alerter.models import FormattedAlert
from polymarket_insider_tracker.ingestor.gamma_client import GammaClient, GammaMarketStats
from polymarket_insider_tracker.ingestor.health import ComponentStatus
from polymarket_insider_tracker.ingestor.models import MarketMetadata, TradeEvent
from polymarket_insider_tracker.ingestor.trade_poller import TradePoller
from polymarket_insider_tracker.pipeline import Pipeline, PipelineState
from polymarket_insider_tracker.pipeline_components import PipelineComponents
from polymarket_insider_tracker.storage.database import DatabaseManager
from tests.fakes import (
    FakeAlertChannel,
    FakeBaseClobClient,
    FakeClock,
    FakeEth,
    FakeGammaClient,
    WiredPipeline,
    make_test_settings,
    publish_after_first_poll,
    run_until,
    wire_pipeline,
)
from tests.fakes import pipeline as pipeline_fakes
from tests.fakes.database import UNUSED_DATABASE_URL, FailingSessionDatabase
from tests.integration._journey_harness import (
    make_sample_trade_event,
    persisted_assessments,
    pipeline_row,
    seeded_server,
    stamped_volume_market,
)

POLL_START = 1_788_983_720.0
PIPELINE_LOGGER = "polymarket_insider_tracker.pipeline"


@pytest.fixture
def trade() -> TradeEvent:
    return make_sample_trade_event()


@pytest.fixture
def niche_market(trade: TradeEvent) -> MarketMetadata:
    """A market whose stamped volume makes the sample trade score 0.45 (above 0.4)."""
    return stamped_volume_market(trade)


class CrashingPoller(TradePoller):
    """A poller whose loop dies with an unexpected error as soon as it starts."""

    async def start(self) -> None:
        raise RuntimeError("poll loop crashed")


class StopDeafPoller(TradePoller):
    """A poller whose loop ignores ``stop()``, so only cancelling its task ends it."""

    async def start(self) -> None:
        await asyncio.Event().wait()


class StopDuringSendChannel(FakeAlertChannel):
    """A delivery during which the operator stops the pipeline that owns the connections."""

    pipeline: Pipeline | None = None

    async def send(self, alert: FormattedAlert) -> bool:
        if self.pipeline is not None:
            await self.pipeline.stop()
        return await super().send(alert)


class DatabaseOutageChannel(FakeAlertChannel):
    """A delivery during which the assessment database becomes unreachable."""

    def __init__(self, name: str, database: FailingSessionDatabase) -> None:
        super().__init__(name)
        self.database = database

    async def send(self, alert: FormattedAlert) -> bool:
        self.database.failure = ConnectionError("database went away")
        return await super().send(alert)


async def _polling_pipeline(
    redis: FakeAsyncRedis, port: int, poller_type: type[TradePoller] = TradePoller
) -> WiredPipeline:
    clock = FakeClock(POLL_START)
    return await wire_pipeline(
        make_test_settings(health_port=port),
        redis=redis,
        eth=FakeEth(transaction_count=100),
        trades=seeded_server(clock),
        poll_clock=clock,
        poller_type=poller_type,
    )


@pytest.mark.parametrize("check", ["state", "connections", "log"])
async def test_unbindable_health_port_fails_start_and_closes_built_connections(
    unused_tcp_port: int, caplog: pytest.LogCaptureFixture, check: str
) -> None:
    # Arrange
    pipeline = Pipeline(make_test_settings(health_port=unused_tcp_port))
    # Act
    with socket.socket() as taken:
        taken.bind(("0.0.0.0", unused_tcp_port))
        taken.listen()
        with caplog.at_level(logging.ERROR, logger=PIPELINE_LOGGER), pytest.raises(OSError):
            await pipeline.start()

    check_state = pipeline.state is PipelineState.ERROR
    check_connections = pipeline.db_manager is None
    check_log = f"Failed to bind health server on port {unused_tcp_port}" in caplog.text

    # Assert
    assert {"state": check_state, "connections": check_connections, "log": check_log}[check]


@pytest.mark.parametrize("check", ["ready", "redis"])
async def test_unreachable_redis_is_reported_down(check: str) -> None:
    # Arrange
    server = FakeServer()
    pipeline = await wire_pipeline(
        make_test_settings(), redis=FakeAsyncRedis(server=server), eth=FakeEth()
    )
    server.connected = False

    # Act
    ready, _reason, summary = await pipeline.check_readiness()

    check_ready = ready is False
    check_redis = summary["redis"] == "down"

    # Assert
    assert {"ready": check_ready, "redis": check_redis}[check]


async def test_uninitialized_redis_is_reported_down() -> None:
    # Arrange
    pipeline = Pipeline(make_test_settings())

    # Act
    components = await pipeline.health_monitor.evaluate_components()

    # Assert
    assert components["redis"] == ComponentStatus(
        status="down", last_error="Redis client not initialized"
    )


@pytest.mark.parametrize("check", ["poller", "timestamp", "health"])
async def test_polled_trade_arrival_time_reaches_the_health_monitor(
    fake_redis: FakeAsyncRedis, unused_tcp_port: int, trade: TradeEvent, check: str
) -> None:
    # Arrange
    clock = FakeClock(POLL_START)
    server = seeded_server(clock)
    pipeline = await wire_pipeline(
        make_test_settings(health_port=unused_tcp_port),
        redis=fake_redis,
        eth=FakeEth(transaction_count=100),
        trades=server,
        poll_clock=clock,
    )
    poller = pipeline.poller
    check_poller = poller is not None
    poller = cast(TradePoller, poller)

    # Act
    await pipeline.start()
    try:
        await publish_after_first_poll(server, pipeline_row(trade, clock))
        await run_until(lambda: poller.status.last_trade_at is not None)
        await pipeline.check_readiness()
    finally:
        await pipeline.stop()

    last_trade_at = poller.status.last_trade_at
    check_timestamp = last_trade_at is not None
    check_health = (
        pipeline.health_monitor.last_trade_time == cast(datetime, last_trade_at).timestamp()
    )

    # Assert
    assert {"poller": check_poller, "timestamp": check_timestamp, "health": check_health}[check]


@pytest.mark.parametrize("check", ["processed", "detection"])
async def test_trade_before_components_are_installed_is_counted_without_detection(
    trade: TradeEvent, check: str
) -> None:
    # Arrange
    pipeline = Pipeline(make_test_settings())

    # Act
    await pipeline.process_trade(trade)

    check_processed = pipeline.stats.trades_processed == 1
    check_detection = (pipeline.stats.signals_generated, pipeline.stats.errors) == (0, 0)

    # Assert
    assert {"processed": check_processed, "detection": check_detection}[check]


@pytest.mark.parametrize("check", ["state", "error", "stop_event"])
async def test_crashing_poller_puts_the_pipeline_into_error(
    fake_redis: FakeAsyncRedis, unused_tcp_port: int, check: str
) -> None:
    # Arrange
    pipeline = await _polling_pipeline(fake_redis, unused_tcp_port, CrashingPoller)
    # Act
    await pipeline.start()
    try:
        await asyncio.wait_for(
            run_until(lambda: pipeline.state is PipelineState.ERROR), timeout=0.5
        )
    finally:
        await pipeline.stop()

    check_state = pipeline.state is PipelineState.ERROR
    check_error = "poll loop crashed" in (pipeline.stats.last_error or "")
    check_stop_event = pipeline.stop_event is not None and pipeline.stop_event.is_set()

    # Assert
    assert {"state": check_state, "error": check_error, "stop_event": check_stop_event}[check]


@pytest.mark.parametrize("check", ["state", "errors"])
async def test_poller_that_ignores_stop_is_cancelled_quietly(
    fake_redis: FakeAsyncRedis, unused_tcp_port: int, check: str
) -> None:
    # Arrange
    pipeline = await _polling_pipeline(fake_redis, unused_tcp_port, StopDeafPoller)
    # Act
    await pipeline.start()
    await asyncio.sleep(0)

    await asyncio.wait_for(pipeline.stop(), timeout=2.0)

    check_state = pipeline.state is PipelineState.STOPPED
    check_errors = pipeline.stats.errors == 0

    # Assert
    assert {"state": check_state, "errors": check_errors}[check]


@pytest.mark.parametrize("check", ["components", "running", "success", "errors"])
async def test_poller_detached_before_its_task_runs_is_never_started(
    fake_redis: FakeAsyncRedis, unused_tcp_port: int, check: str
) -> None:
    # Arrange
    pipeline = await _polling_pipeline(fake_redis, unused_tcp_port)
    check_components = pipeline.components is not None and pipeline.poller is not None
    components = cast(PipelineComponents, pipeline.components)
    poller = cast(TradePoller, pipeline.poller)

    # Act
    await pipeline.start()
    pipeline.install_components(dataclasses.replace(components, trade_poller=None))
    try:
        for _ in range(20):
            await asyncio.sleep(0)
    finally:
        await pipeline.stop()

    check_running = poller.is_running is False
    check_success = poller.status.last_success_at is None
    check_errors = pipeline.stats.errors == 0

    # Assert
    assert {
        "components": check_components,
        "running": check_running,
        "success": check_success,
        "errors": check_errors,
    }[check]


@pytest.mark.parametrize("check", ["running", "error"])
async def test_failed_metadata_crawl_is_counted_and_ingestion_keeps_running(
    fake_redis: FakeAsyncRedis, unused_tcp_port: int, check: str
) -> None:
    # Arrange
    clob = FakeBaseClobClient()
    clob.markets_error = ConnectionError("clob unreachable")
    pipeline = await wire_pipeline(
        make_test_settings(health_port=unused_tcp_port),
        redis=fake_redis,
        eth=FakeEth(),
        clob=clob,
        clob_max_retries=0,
    )
    # Act
    await pipeline.start()
    try:
        await run_until(lambda: pipeline.stats.errors >= 1)
        check_running = pipeline.state is PipelineState.RUNNING
    finally:
        await pipeline.stop()

    check_error = "initial sync failed" in (pipeline.stats.last_error or "")

    # Assert
    assert {"running": check_running, "error": check_error}[check]


@pytest.mark.parametrize(
    ("clob_error", "expected"),
    [
        (None, ("gamma ranked refresh failed: too many open files", 0)),
        (
            ConnectionError("CLOB unavailable"),
            (
                "Market metadata sync: All 1 attempts failed for get_markets_page. "
                "gamma ranked refresh failed: too many open files",
                1,
            ),
        ),
    ],
)
async def test_health_reports_an_unexpected_ranked_failure_during_startup(
    fake_redis: FakeAsyncRedis,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    clob_error: Exception | None,
    expected: tuple[str, int],
) -> None:
    # Arrange
    clob = FakeBaseClobClient()
    clob.markets_error = clob_error
    release_clob = threading.Event()
    gamma = FakeGammaClient(raise_error=OSError("too many open files"))
    read_ranked = gamma.get_ranked_market_stats

    async def read_then_release_clob() -> dict[str, GammaMarketStats]:
        release_clob.set()
        return await read_ranked()

    monkeypatch.setattr(gamma, "get_ranked_market_stats", read_then_release_clob)
    monkeypatch.setattr(pipeline_fakes, "FakeGammaClient", lambda: gamma)
    caplog.set_level(logging.INFO, logger="polymarket_insider_tracker.ingestor.metadata_sync")
    pipeline = await wire_pipeline(
        make_test_settings().model_copy(update={"health_host": "127.0.0.1", "health_port": 0}),
        redis=fake_redis,
        eth=FakeEth(),
        clob=clob,
        clob_max_retries=0,
        crawl_gate=release_clob,
    )

    # Act
    await pipeline.start()
    try:
        await run_until(
            lambda: pipeline.stats.errors > 0 or "Market metadata sync started" in caplog.messages
        )
        port = pipeline.health_monitor.http_addresses[0][1]
        async with httpx.AsyncClient(trust_env=False) as http:
            response = await http.get(f"http://127.0.0.1:{port}/health")
        observed = (response.json()["last_error"], pipeline.stats.errors)
    finally:
        release_clob.set()
        await pipeline.stop()

    # Assert
    assert observed == expected


async def test_trade_polling_continues_while_gamma_waits_for_a_page(
    fake_redis: FakeAsyncRedis,
    unused_tcp_port: int,
    trade: TradeEvent,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Arrange
    blocked = asyncio.Event()
    clock = FakeClock(POLL_START)
    server = seeded_server(clock)

    async def gamma_response(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/markets":
            return httpx.Response(200, json=[])
        if "after_cursor" not in request.url.params:
            return httpx.Response(
                200, json={"markets": [{"conditionId": "first"}], "next_cursor": "next"}
            )
        blocked.set()
        await asyncio.Event().wait()
        return httpx.Response(200, json={"markets": []})

    async with httpx.AsyncClient(
        base_url="https://test.invalid", transport=httpx.MockTransport(gamma_response)
    ) as http:
        monkeypatch.setattr(
            pipeline_fakes, "FakeGammaClient", lambda: GammaClient(http_client=http, page_limit=1)
        )
        pipeline = await wire_pipeline(
            make_test_settings(health_port=unused_tcp_port),
            redis=fake_redis,
            eth=FakeEth(transaction_count=100),
            trades=server,
            poll_clock=clock,
        )
        poller = cast(TradePoller, pipeline.poller)

        # Act
        await pipeline.start()
        try:
            await asyncio.wait_for(blocked.wait(), timeout=5)
            row = pipeline_row(trade, clock)
            expected = datetime.fromtimestamp(cast(int, row["timestamp"]), UTC)
            await publish_after_first_poll(server, row)
            await run_until(lambda: poller.status.last_trade_at == expected)
            observed = poller.status.last_trade_at
        finally:
            await pipeline.stop()

    # Assert
    assert observed == expected


@pytest.mark.parametrize("check", ["state", "errors", "idle"])
async def test_stop_during_a_blocked_metadata_crawl_cancels_it_quietly(
    fake_redis: FakeAsyncRedis, unused_tcp_port: int, check: str
) -> None:
    # Arrange
    gate = threading.Event()
    log: list[str] = []
    pipeline = await wire_pipeline(
        make_test_settings(health_port=unused_tcp_port),
        redis=fake_redis,
        eth=FakeEth(),
        crawl_gate=gate,
        state_log=log,
    )
    # Act
    await pipeline.start()
    try:
        await run_until(lambda: "metadata:syncing" in log)
        await asyncio.wait_for(pipeline.stop(), timeout=2.0)
    finally:
        gate.set()

    check_state = pipeline.state is PipelineState.STOPPED
    check_errors = pipeline.stats.errors == 0
    check_idle = "metadata:idle" not in log

    # Assert
    assert {"state": check_state, "errors": check_errors, "idle": check_idle}[check]


@pytest.mark.parametrize("check", ["deliveries", "alerts", "log"])
async def test_refused_delivery_is_logged_with_its_disposition(
    fake_redis: FakeAsyncRedis,
    trade: TradeEvent,
    niche_market: MarketMetadata,
    caplog: pytest.LogCaptureFixture,
    check: str,
) -> None:
    # Arrange
    channel = FakeAlertChannel("discord", accepting=False)
    pipeline = await wire_pipeline(
        make_test_settings(persist_assessments=False, alert_threshold=0.4),
        redis=fake_redis,
        eth=FakeEth(transaction_count=0),
        market=niche_market,
        channels=[channel],
    )

    # Act
    with caplog.at_level(logging.WARNING, logger=PIPELINE_LOGGER):
        await pipeline.process_trade(trade)

    check_deliveries = len(channel.deliveries) == 1
    check_alerts = pipeline.stats.alerts_sent == 0
    check_log = "Alert dispatch disposition=failed (0/1 succeeded)" in caplog.text

    # Assert
    assert {"deliveries": check_deliveries, "alerts": check_alerts, "log": check_log}[check]


@pytest.mark.parametrize("check", ["signals", "rows"])
async def test_below_threshold_assessment_is_not_persisted_when_disabled(
    fake_redis: FakeAsyncRedis,
    db_manager: DatabaseManager,
    async_engine: AsyncEngine,
    trade: TradeEvent,
    check: str,
) -> None:
    # Arrange
    pipeline = await wire_pipeline(
        make_test_settings(persist_assessments=False),
        redis=fake_redis,
        eth=FakeEth(),
        db_manager=db_manager,
    )

    # Act
    await pipeline.process_trade(trade)

    check_signals = pipeline.stats.signals_generated == 1
    check_rows = await persisted_assessments(async_engine) == []

    # Assert
    assert {"signals": check_signals, "rows": check_rows}[check]


@pytest.mark.parametrize("check", ["deliveries", "row", "errors", "last_error", "message"])
async def test_database_lost_during_delivery_keeps_the_pending_row_and_counts_both_failures(
    fake_redis: FakeAsyncRedis,
    async_engine: AsyncEngine,
    trade: TradeEvent,
    niche_market: MarketMetadata,
    check: str,
) -> None:
    # Arrange
    database = FailingSessionDatabase(UNUSED_DATABASE_URL)
    database.attach_async_engine(async_engine)
    channel = DatabaseOutageChannel("discord", database)
    pipeline = await wire_pipeline(
        make_test_settings(alert_threshold=0.4),
        redis=fake_redis,
        eth=FakeEth(transaction_count=0),
        market=niche_market,
        db_manager=database,
        channels=[channel],
    )

    # Act
    await pipeline.process_trade(trade)

    check_deliveries = len(channel.deliveries) == 1
    rows = await persisted_assessments(async_engine)
    check_row = [row.delivery_disposition for row in rows] == ["unrecorded"]
    check_errors = pipeline.stats.errors == 2
    check_last_error = pipeline.stats.last_error is not None
    check_message = "Failed to persist risk assessment" in (pipeline.stats.last_error or "")

    # Assert
    assert {
        "deliveries": check_deliveries,
        "row": check_row,
        "errors": check_errors,
        "last_error": check_last_error,
        "message": check_message,
    }[check]


@pytest.mark.parametrize("check", ["state", "connections", "deliveries", "row", "errors"])
async def test_stop_during_delivery_keeps_the_pending_row_without_an_error(
    fake_redis: FakeAsyncRedis,
    db_manager: DatabaseManager,
    async_engine: AsyncEngine,
    unused_tcp_port: int,
    trade: TradeEvent,
    niche_market: MarketMetadata,
    check: str,
) -> None:
    # Arrange
    channel = StopDuringSendChannel("discord")
    pipeline = await wire_pipeline(
        make_test_settings(alert_threshold=0.4, health_port=unused_tcp_port),
        redis=fake_redis,
        eth=FakeEth(transaction_count=0),
        market=niche_market,
        db_manager=db_manager,
        channels=[channel],
        owns_connections=True,
    )
    channel.pipeline = pipeline
    # Act
    await pipeline.start()

    await pipeline.process_trade(trade)

    check_state = pipeline.state is PipelineState.STOPPED
    check_connections = pipeline.db_manager is None
    check_deliveries = len(channel.deliveries) == 1
    rows = await persisted_assessments(async_engine)
    check_row = [row.delivery_disposition for row in rows] == ["unrecorded"]
    check_errors = pipeline.stats.errors == 0

    # Assert
    assert {
        "state": check_state,
        "connections": check_connections,
        "deliveries": check_deliveries,
        "row": check_row,
        "errors": check_errors,
    }[check]
