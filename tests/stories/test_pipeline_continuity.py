"""Pipeline continuity stories (PIPE-01..03): the durable boundary, restart and replay, and loss.

FR-04: the tracker keeps a durable complete-through boundary, a recent identity window and loss
events in Redis, and records ``restart-beyond-horizon`` before re-anchoring. These stories restart
the production assembly on the same backends and observe Redis, stored rows and HTTP.
"""

from __future__ import annotations

import json

import pytest
from tests.fakes import make_test_settings, trade_row, v2_row
from tests.integration._journey_harness import (
    make_sample_trade_event,
    pipeline_row,
    stamped_volume_market,
)
from tests.stories._boundaries import Boundaries
from tests.stories._harness import (
    StoryApp,
    assessment_rows,
    cache_market,
    redis_hash,
    redis_list,
    wait_for,
)
from tests.stories.conftest import StoryAppFactory

from polymarket_insider_tracker.endpoints import OFFICIAL_V2_TRADES_URL
from polymarket_insider_tracker.ingestor.models import TradeEvent
from polymarket_insider_tracker.ingestor.observation_boundary import (
    KEY_PREFIX,
    Checkpoint,
    source_id,
)

story = pytest.mark.story
PREFIX = f"{KEY_PREFIX}{source_id(OFFICIAL_V2_TRADES_URL, 'all')}:"
CHECKPOINT_KEY = f"{PREFIX}checkpoint"
LOSS_EVENTS_KEY = f"{PREFIX}loss-events"
HORIZON_SECONDS = 600
# The bounded walk reads at most 20 pages; 21 one-row pages newer than the boundary cannot be
# proven complete in one cycle.
UNPROVABLE_ROWS = 21


def trade_id(transaction: int) -> str:
    return "0x" + f"{transaction:064x}"


async def held(app: StoryApp) -> StoryApp:
    await wait_for(app.is_ready)
    await wait_for(app.held_between_cycles)
    return app


async def process(app: StoryApp, trade: TradeEvent, transaction: int) -> None:
    row = pipeline_row(trade, app.boundaries.clock, transaction)
    row["timestamp"] = int(app.boundaries.clock()) - 1
    app.boundaries.trades.publish(v2_row(row))
    await app.next_cycle()


@story("PIPE-01.AC-1", "PIPE-01.AC-2")
async def test_the_complete_through_boundary_is_durable_in_redis(
    story_app: StoryAppFactory, boundaries: Boundaries
) -> None:
    boundaries.seed_history()
    boundaries.pacer.pause()
    async with story_app(make_test_settings(trades_url=None, dry_run=True)) as app:
        await held(app)
        await app.next_cycle()
        running = Checkpoint.from_mapping(await redis_hash(app.backends, CHECKPOINT_KEY))
    after_stop = Checkpoint.from_mapping(await redis_hash(app.backends, CHECKPOINT_KEY))

    assert running.coverage == after_stop.coverage == "all"
    assert after_stop.boundary_time >= running.boundary_time
    assert after_stop.written_at >= running.written_at


@story("PIPE-02.AC-1", "PIPE-02.AC-2")
async def test_a_restart_resumes_the_boundary_and_never_reassesses_a_replayed_trade(
    story_app: StoryAppFactory, boundaries: Boundaries
) -> None:
    trade = make_sample_trade_event()
    settings = make_test_settings(trades_url=None, dry_run=True, alert_threshold=0.4)
    boundaries.seed_history()
    boundaries.pacer.pause()
    async with story_app(settings) as first:
        await cache_market(first.backends, stamped_volume_market(trade))
        await held(first)
        await process(first, trade, 9)
    boundaries.clock.advance(5)
    async with story_app(
        make_test_settings(trades_url=None, dry_run=True, alert_threshold=0.4)
    ) as second:
        await held(second)
        await process(second, trade, 77)
        rows = await assessment_rows(second.backends)
        loss_events = await redis_list(second.backends, LOSS_EVENTS_KEY)

    assert sorted(row.trade_id for row in rows) == sorted([trade_id(9), trade_id(77)])
    assert loss_events == []


@story("PIPE-03.AC-1", "PIPE-03.AC-2")
async def test_a_restart_beyond_the_horizon_records_a_durable_loss_event(
    story_app: StoryAppFactory, boundaries: Boundaries
) -> None:
    boundaries.seed_history()
    boundaries.pacer.pause()
    async with story_app(make_test_settings(trades_url=None, dry_run=True)) as first:
        await held(first)
    boundaries.clock.advance(HORIZON_SECONDS + 60)
    async with story_app(make_test_settings(trades_url=None, dry_run=True)) as second:
        await wait_for(second.held_between_cycles)
        loss_events = await redis_list(second.backends, LOSS_EVENTS_KEY)
        metrics = await second.client.metrics()

    reasons = [json.loads(event)["reason"] for event in loss_events]
    assert reasons == ["restart-beyond-horizon"]
    assert 'polymarket_ingest_loss_events_total{reason="restart-beyond-horizon"}' in metrics.text


@story("PIPE-03.AC-3")
async def test_an_unprovable_page_freezes_the_boundary_and_is_visible_as_degraded(
    story_app: StoryAppFactory, boundaries: Boundaries
) -> None:
    boundaries.seed_history()
    boundaries.pacer.pause()
    async with story_app(make_test_settings(trades_url=None, dry_run=True)) as app:
        app.use_available_database_checker()
        await held(app)
        before = Checkpoint.from_mapping(await redis_hash(app.backends, CHECKPOINT_KEY))
        boundaries.clock.advance(UNPROVABLE_ROWS + 5)
        boundaries.trades.page_size = 1
        now = boundaries.now()
        for offset in range(UNPROVABLE_ROWS, 0, -1):
            row = trade_row(timestamp=now - offset, transaction=100 + offset, wallet=offset)
            boundaries.trades.publish(v2_row(row))
        await app.next_cycle()
        frozen = Checkpoint.from_mapping(await redis_hash(app.backends, CHECKPOINT_KEY))
        ready = await app.client.ready()
        health = await app.client.health()
        losses = await redis_list(app.backends, LOSS_EVENTS_KEY)

    ingestion = health.json()["components"]["ingestion"]
    assert frozen.boundary_time == before.boundary_time
    assert ready.status == 200
    assert ready.json()["components"] == {"database": "up", "redis": "up", "ingestion": "degraded"}
    assert health.json()["components"]["database"]["status"] == "up"
    assert health.json()["status"] == "degraded"
    assert ingestion["status"] == "degraded"
    assert "possible-data-loss" in ingestion["last_error"]
    assert losses == []
