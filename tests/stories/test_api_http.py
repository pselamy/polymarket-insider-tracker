"""HTTP API stories (API-01..16) against the production assembly over loopback TCP.

Every scenario starts the real pipeline through ``build_components`` (``story_app``), drives it only
through its outer boundaries, and observes only what an orchestrator, operator or scraper sees:
the status, content type and body of ``/live``, ``/ready``, ``/health`` and ``/metrics``.
"""

from __future__ import annotations

import asyncio
import socket
import time
from typing import Any

import aiohttp
import pytest
from tests.fakes import make_test_settings, trade_row, v2_row
from tests.stories._backends import StoryBackends
from tests.stories._boundaries import (
    DISCORD_SECRET,
    DISCORD_WEBHOOK,
    HANG,
    TELEGRAM_SECRET,
    Boundaries,
)
from tests.stories._harness import StoryApp, StoryClient, bind_settings, wait_for
from tests.stories.conftest import StoryAppFactory

from polymarket_insider_tracker.config import Settings
from polymarket_insider_tracker.pipeline import Pipeline

story = pytest.mark.story
REDIS_SECRET = "story-redis-password"


def settings(**overrides: Any) -> Settings:
    """Story settings on the default v2 trades URL."""
    return make_test_settings(trades_url=None, **overrides)


async def ready_app(app: StoryApp) -> StoryApp:
    await wait_for(app.is_ready)
    return app


@story("API-01.AC-1")
async def test_live_answers_while_the_pipeline_runs(
    story_app: StoryAppFactory, boundaries: Boundaries
) -> None:
    boundaries.seed_history()
    async with story_app(settings()) as app:
        answer = await app.client.live()

    assert answer.status == 200
    assert answer.content_type == "application/json"
    assert answer.json() == {"live": True}


@story("API-02.AC-1", "API-09.AC-1", "OPEN-03.AC-1")
async def test_ready_lists_every_component_up_after_a_successful_acquisition(
    story_app: StoryAppFactory, boundaries: Boundaries
) -> None:
    boundaries.seed_history()
    async with story_app(settings()) as app:
        await ready_app(app)
        ready = await app.client.ready()
        health = await app.client.health()

    assert ready.status == 200
    assert ready.json() == {
        "ready": True,
        "components": {"database": "up", "redis": "up", "ingestion": "up"},
    }
    assert health.status == 200
    assert health.json()["status"] == "healthy"
    assert health.json()["last_error"] is None


@story("API-03.AC-1", "API-03.AC-2", "API-08.AC-1")
async def test_a_redis_outage_fails_readiness_and_recovery_restores_it(
    story_app: StoryAppFactory, boundaries: Boundaries
) -> None:
    boundaries.seed_history()
    async with story_app(settings()) as app:
        await ready_app(app)
        boundaries.redis_outage.state = ConnectionError("Error 111 connecting to redis")
        down = await app.client.ready()
        unhealthy = await app.client.health()
        boundaries.redis_outage.state = None
        recovered = await app.client.ready()

    assert down.status == 503
    assert down.json() == {
        "ready": False,
        "reason": "redis_unreachable",
        "components": {"database": "up", "redis": "down", "ingestion": "up"},
    }
    assert unhealthy.status == 503
    assert unhealthy.json()["status"] == "unhealthy"
    assert unhealthy.json()["components"]["redis"]["status"] == "down"
    assert "Error 111 connecting to redis" in unhealthy.json()["components"]["redis"]["last_error"]
    assert recovered.status == 200
    assert recovered.json()["components"]["redis"] == "up"


@story("API-03.AC-3", "API-03.AC-4")
async def test_a_database_outage_outranks_a_simultaneous_redis_outage_on_ready(
    story_app: StoryAppFactory, boundaries: Boundaries
) -> None:
    boundaries.seed_history()
    async with story_app(settings()) as app:
        await ready_app(app)
        boundaries.database_outage.state = ConnectionError("database connection refused")
        boundaries.redis_outage.state = ConnectionError("Error 111 connecting to redis")
        both_down = await app.client.ready()
        boundaries.database_outage.state = None
        redis_down = await app.client.ready()
        boundaries.redis_outage.state = None
        boundaries.database_outage.state = ConnectionError("database connection refused")
        database_down = await app.client.ready()
        health = await app.client.health()
        boundaries.database_outage.state = None
        recovered = await app.client.ready()

    assert both_down.status == 503
    assert both_down.json() == {
        "ready": False,
        "reason": "database_unreachable",
        "components": {"database": "down", "redis": "down", "ingestion": "up"},
    }
    assert redis_down.status == 503
    assert redis_down.json()["reason"] == "redis_unreachable"
    assert redis_down.json()["components"] == {"database": "up", "redis": "down", "ingestion": "up"}
    assert database_down.status == 503
    assert database_down.json()["reason"] == "database_unreachable"
    assert health.json()["components"]["database"]["status"] == "down"
    assert "database connection refused" in health.json()["components"]["database"]["last_error"]
    assert recovered.status == 200
    assert recovered.json()["components"] == {"database": "up", "redis": "up", "ingestion": "up"}


@story("API-04.AC-1", "OPS-04.AC-1")
async def test_a_failed_ingestion_worker_outranks_a_redis_outage_on_ready(
    story_app: StoryAppFactory, boundaries: Boundaries
) -> None:
    boundaries.seed_history()
    async with story_app(settings()) as app:
        await ready_app(app)
        boundaries.redis_outage.state = ConnectionError("redis down")
        boundaries.trades_down = 401
        await wait_for(lambda: _ingestion_down(app))
        ready = await app.client.ready()

    assert ready.status == 503
    assert ready.json() == {
        "ready": False,
        "reason": "ingestion_worker_failed",
        "components": {"database": "up", "redis": "down", "ingestion": "down"},
    }


async def _ingestion_down(app: StoryApp) -> bool:
    components: dict[str, str] = (await app.client.ready()).json()["components"]
    return components["ingestion"] == "down"


@story("API-05.AC-1")
async def test_a_source_that_never_answered_is_not_ready(
    story_app: StoryAppFactory, boundaries: Boundaries
) -> None:
    boundaries.pacer.pause()
    boundaries.trades_down = 503
    async with story_app(settings()) as app:
        await wait_for(app.held_between_cycles)
        ready = await app.client.ready()
        health = await app.client.health()

    assert ready.status == 503
    assert ready.json()["components"]["ingestion"] == "down"
    assert ready.json()["reason"] == "ingestion_worker_failed"
    ingestion = health.json()["components"]["ingestion"]
    assert "has not completed a successful acquisition" in ingestion["last_error"]
    assert health.json()["last_acquisition_time"] is None


@story("API-06.AC-1", "API-06.AC-2", "API-05.AC-2", "API-13.AC-2")
async def test_a_failing_source_is_degraded_while_fresh_then_down_once_stale(
    story_app: StoryAppFactory, boundaries: Boundaries
) -> None:
    boundaries.seed_history()
    boundaries.pacer.pause()
    async with story_app(settings()) as app:
        await wait_for(app.held_between_cycles)
        boundaries.trades_down = 503
        await app.next_cycle()
        degraded_ready = await app.client.ready()
        degraded_metrics = await app.client.metrics()
        degraded_health = await app.client.health()
        boundaries.clock.advance(61)
        stale_ready = await app.client.ready()
        stale_health = await app.client.health()

    assert degraded_ready.status == 200
    assert degraded_ready.json()["components"]["ingestion"] == "degraded"
    assert "polymarket_health_status 0.5" in degraded_metrics.text
    assert degraded_health.status == 200
    assert degraded_health.json()["status"] == "degraded"
    assert "503" in degraded_health.json()["components"]["ingestion"]["last_error"]
    assert stale_ready.status == 503
    assert stale_ready.json()["components"]["ingestion"] == "down"
    stale_error = stale_health.json()["components"]["ingestion"]["last_error"]
    assert "last successful acquisition was" in stale_error
    assert "staleness bound 60s" in stale_error


@story("API-07.AC-1", "API-07.AC-2")
async def test_health_separates_acquisition_and_trade_freshness_for_a_quiet_market(
    story_app: StoryAppFactory, boundaries: Boundaries
) -> None:
    boundaries.seed_history()
    boundaries.pacer.pause()
    boundaries.await_probes_without_real_time_timeout()
    async with story_app(settings()) as app:
        await wait_for(app.held_between_cycles)
        boundaries.trades.publish(
            v2_row(trade_row(timestamp=int(boundaries.clock()), transaction=7))
        )
        await app.next_cycle()
        traded = (await app.client.health()).json()
        for _ in range(20):
            await app.next_cycle()
            assert (await app.client.ready()).status == 200  # the orchestrator's probe cadence
        quiet = await app.client.health()

    body = quiet.json()
    assert traded["last_trade_time"] == traded["last_acquisition_time"]
    assert traded["trade_freshness_seconds"] == traded["acquisition_freshness_seconds"] == 5.0
    assert quiet.status == 200
    assert body["status"] == "healthy"
    assert body["last_trade_time"] == traded["last_trade_time"]
    assert body["trade_freshness_seconds"] == 105.0
    assert body["last_acquisition_time"] == traded["last_acquisition_time"] + 100.0
    assert body["acquisition_freshness_seconds"] == 5.0


@story("API-10.AC-1", "API-10.AC-2")
@pytest.mark.parametrize(
    ("threshold", "status", "ready_status"),
    [(0.8, "unreachable", 200), (0.4, "reachable", 200)],
)
async def test_health_reports_whether_the_threshold_can_alert_without_changing_status(
    story_app: StoryAppFactory,
    boundaries: Boundaries,
    threshold: float,
    status: str,
    ready_status: int,
) -> None:
    boundaries.seed_history()
    async with story_app(settings(alert_threshold=threshold)) as app:
        await ready_app(app)
        health = await app.client.health()
        ready = await app.client.ready()

    assert health.status == 200
    assert ready.status == ready_status
    alert_path = health.json()["alert_path"]
    assert alert_path["status"] == status
    assert alert_path["threshold"] == f"{threshold:.3f}"
    assert alert_path["ceiling"] == "0.450"


@story("API-11.AC-1")
async def test_health_and_metrics_never_carry_a_credential(
    story_app: StoryAppFactory, boundaries: Boundaries
) -> None:
    boundaries.seed_history()
    configured = settings(
        discord_enabled=True,
        discord_webhook_url=DISCORD_WEBHOOK,
        telegram_enabled=True,
        telegram_bot_token=TELEGRAM_SECRET,
        telegram_chat_id="4242",
    )
    async with story_app(configured) as app:
        await ready_app(app)
        boundaries.redis_outage.state = ConnectionError(
            f"cannot reach redis://:{REDIS_SECRET}@10.0.0.9:6379/0"
        )
        bodies = [(await app.client.health()).text, (await app.client.metrics()).text]

    assert "redis_unreachable" not in bodies[0]
    assert '"status": "down"' in bodies[0]
    for body in bodies:
        for secret in (REDIS_SECRET, DISCORD_SECRET, TELEGRAM_SECRET):
            assert secret not in body


METRIC_NAMES = (
    "polymarket_health_status",
    "polymarket_ingest_state",
    "polymarket_ingest_requests_total",
    "polymarket_ingest_rows_total",
    "polymarket_ingest_loss_events_total",
    "polymarket_ingest_request_duration_seconds",
)


@story("API-12.AC-1", "API-13.AC-1", "API-15.AC-1")
async def test_metrics_scrape_serves_prometheus_text_with_health_and_ingest_series(
    story_app: StoryAppFactory, boundaries: Boundaries
) -> None:
    boundaries.seed_history()
    async with story_app(settings()) as app:
        await ready_app(app)
        metrics = await app.client.metrics()

    assert metrics.status == 200
    assert metrics.content_type == "text/plain"
    for name in METRIC_NAMES:
        assert f"# HELP {name.removesuffix('_total')}" in metrics.text, name
    assert "polymarket_health_status 1.0" in metrics.text


@story("API-13.AC-3")
async def test_the_health_gauge_reads_zero_while_a_dependency_is_down(
    story_app: StoryAppFactory, boundaries: Boundaries
) -> None:
    boundaries.seed_history()
    async with story_app(settings()) as app:
        await ready_app(app)
        boundaries.redis_outage.state = ConnectionError("redis down")
        metrics = await app.client.metrics()

    assert "polymarket_health_status 0.0" in metrics.text


def _free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port: int = probe.getsockname()[1]
        return port


@story("API-14.AC-1")
async def test_every_route_answers_on_the_configured_port(
    boundaries: Boundaries, story_backends: StoryBackends
) -> None:
    boundaries.seed_history()
    port = _free_port()
    pipeline = Pipeline(bind_settings(settings(), story_backends, port))
    await pipeline.start()
    try:
        async with aiohttp.ClientSession() as session:
            client = StoryClient(session, port)
            await wait_for(lambda: _answers_ready(client))
            statuses = [(await client.get(route)).status for route in ROUTES]
    finally:
        await pipeline.stop()

    assert statuses == [200, 200, 200, 200]
    assert port_is_free(port)


ROUTES = ("/live", "/ready", "/health", "/metrics")


async def _answers_ready(client: StoryClient) -> bool:
    return (await client.ready()).status == 200


def port_is_free(port: int) -> bool:
    try:
        with socket.create_server(("0.0.0.0", port)):
            return True
    except OSError:
        return False


@story("API-14.AC-2")
async def test_an_occupied_health_port_fails_start_loudly(
    boundaries: Boundaries, story_backends: StoryBackends
) -> None:
    boundaries.seed_history()
    with socket.create_server(("0.0.0.0", 0)) as occupant:
        port: int = occupant.getsockname()[1]
        pipeline = Pipeline(bind_settings(settings(), story_backends, port))
        with pytest.raises(OSError, match=str(port)):
            await pipeline.start()

    assert pipeline.health_monitor.http_addresses == []


@story("API-16.AC-1")
async def test_a_hung_redis_probe_is_answered_down_within_one_bounded_budget(
    story_app: StoryAppFactory, boundaries: Boundaries
) -> None:
    boundaries.seed_history()
    async with story_app(settings()) as app:
        await ready_app(app)
        boundaries.redis_outage.state = HANG
        started = time.monotonic()
        ready = await asyncio.wait_for(app.client.ready(), 2.0)
        elapsed = time.monotonic() - started
        health = await asyncio.wait_for(app.client.health(), 2.0)

    assert elapsed < 1.0
    assert ready.status == 503
    assert ready.json()["reason"] == "redis_unreachable"
    assert "timed out" in health.json()["components"]["redis"]["last_error"]


@story("OPEN-02.AC-1")
async def test_health_nests_ingestion_and_trades(
    story_app: StoryAppFactory, boundaries: Boundaries
) -> None:
    # Arrange
    boundaries.seed_history()
    boundaries.pacer.pause()
    async with story_app(settings()) as app:
        await wait_for(app.held_between_cycles)
        # Act
        boundaries.trades.publish(
            v2_row(trade_row(timestamp=int(boundaries.clock()), transaction=7))
        )
        await app.next_cycle()
        body = (await app.client.health()).json()

    # Assert
    assert (
        "ingestion" in body["components"],
        "trades" in body["streams"],
        "ingestion" in body,
        "trades" in body,
    ) == (True, True, False, False)
