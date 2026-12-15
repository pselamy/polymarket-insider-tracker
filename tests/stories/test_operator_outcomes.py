"""Operator outcome stories (OPS-01..04) and assessment dispositions (ASSESS-01..04).

The caller-visible results here are outbound Discord/Telegram requests, stored assessment rows,
Redis keys and ``/health``. The production assembly runs end to end: trades query → enrichment →
both detectors → scoring → persistence → delivery or suppression. Score literals are derived from
the fixture inputs and the recorded scoring configuration (cross-stage math), not copied from runs.
"""

from __future__ import annotations

import json
import logging
from decimal import Decimal
from typing import Any

import httpx
import pytest
from tests.fakes import make_test_settings, transfer_log, v2_row
from tests.integration._journey_harness import (
    make_sample_trade_event,
    market_for_trade,
    pipeline_row,
    stamped_volume_market,
)
from tests.stories._boundaries import DISCORD_HOST, DISCORD_WEBHOOK, TELEGRAM_SECRET, Boundaries
from tests.stories._harness import (
    StoryApp,
    assessment_rows,
    cache_market,
    drop_assessment_table,
    drop_table,
    redis_keys,
    redis_ttl,
    wait_for,
)
from tests.stories.conftest import StoryAppFactory

from polymarket_insider_tracker.config import Settings
from polymarket_insider_tracker.ingestor.models import MarketMetadata, TradeEvent
from polymarket_insider_tracker.profiler.funding import USDC_BRIDGED
from polymarket_insider_tracker.storage.models import RiskAssessmentModel

story = pytest.mark.story

AMBIGUITY_WINDOW_SECONDS = 60  # the dispatcher's documented hold for an unknown outcome
# Size-only scoring of the $5000 x $0.65 = $3250 BUY (wallet group non-scoring pre-T027):
SIZE_WEIGHT = Decimal("0.35")
NICHE_WEIGHT = Decimal("0.25")
# Stamped $10,000 Gamma volume: ratio 0.325 saturates the 3x cap -> 0.5 x 1.5 niche = 0.750.
STAMPED_SIZE_CONFIDENCE = Decimal("0.750")
# No observed volume: the category fallback gives 0.200.
VOLUME_LESS_SIZE_CONFIDENCE = Decimal("0.200")
RAW_FRESH_WALLET_CONFIDENCE = Decimal("0.700")  # base 0.5 + brand-new 0.2, recorded not scored


def size_only_score(size_confidence: Decimal) -> Decimal:
    return (size_confidence * SIZE_WEIGHT + size_confidence * NICHE_WEIGHT).quantize(
        Decimal("0.001")
    )


def alerting_settings(**overrides: Any) -> Settings:
    """Both channels configured, on the default v2 URL, with the journeys' 0.4 threshold."""
    values: dict[str, Any] = {
        "trades_url": None,
        "alert_threshold": 0.4,
        "discord_enabled": True,
        "discord_webhook_url": DISCORD_WEBHOOK,
        "telegram_enabled": True,
        "telegram_bot_token": TELEGRAM_SECRET,
        "telegram_chat_id": "4242",
    }
    return make_test_settings(**{**values, **overrides})


async def prepare(app: StoryApp, market: MarketMetadata) -> StoryApp:
    """Cache ``market`` like a completed metadata sync, then hold the ready pipeline."""
    await cache_market(app.backends, market)
    await wait_for(app.is_ready)
    await wait_for(app.held_between_cycles)
    return app


async def publish_and_process(app: StoryApp, trade: TradeEvent, transaction: int) -> None:
    """Publish one qualifying trade row and run the one acquisition cycle that processes it.

    The poller awaits each trade's detection, scoring, persistence and delivery inside its
    cycle, so a completed cycle means the trade's outcomes are observable.
    """
    row = pipeline_row(trade, app.boundaries.clock, transaction)
    row["timestamp"] = int(app.boundaries.clock()) - 1
    app.boundaries.trades.publish(v2_row(row))
    await app.next_cycle()


def channel_states(row: RiskAssessmentModel) -> dict[str, str] | None:
    return json.loads(row.delivery_channels) if row.delivery_channels else None


@story("OPS-01.AC-1", "OPS-01.AC-2", "ASSESS-02.AC-1", "ASSESS-04.AC-1")
async def test_a_dry_run_persists_the_alert_assessment_and_delivers_nothing(
    story_app: StoryAppFactory, boundaries: Boundaries
) -> None:
    trade = make_sample_trade_event()
    boundaries.seed_history()
    boundaries.pacer.pause()
    async with story_app(alerting_settings(dry_run=True)) as app:
        await prepare(app, stamped_volume_market(trade))
        await publish_and_process(app, trade, 9)
        rows = await assessment_rows(app.backends)
        dedup = await redis_keys(app.backends, "alert:dedup:*")
        ambiguous = await redis_keys(app.backends, "alert:ambiguous:*")

    assert len(rows) == 1
    row = rows[0]
    assert (row.should_alert, row.dry_run, row.delivery_disposition) == (True, True, "dry_run")
    assert channel_states(row) == {"discord": "dry_run", "telegram": "dry_run"}
    assert row.size_anomaly_confidence == STAMPED_SIZE_CONFIDENCE
    assert row.weighted_score == size_only_score(STAMPED_SIZE_CONFIDENCE) == Decimal("0.450")
    assert row.fresh_wallet_confidence == RAW_FRESH_WALLET_CONFIDENCE
    assert row.threshold_at_eval == Decimal("0.400")
    assert row.wallet_address == trade.wallet_address.lower()
    assert boundaries.discord.requests == [] and boundaries.telegram.requests == []
    assert dedup == [] and ambiguous == []


@story("ASSESS-01.AC-1")
async def test_a_below_threshold_assessment_is_stored_and_never_delivered(
    story_app: StoryAppFactory, boundaries: Boundaries
) -> None:
    trade = make_sample_trade_event()
    boundaries.seed_history()
    boundaries.pacer.pause()
    async with story_app(alerting_settings()) as app:
        await prepare(app, market_for_trade(trade, "science"))
        await publish_and_process(app, trade, 9)
        rows = await assessment_rows(app.backends)

    assert len(rows) == 1
    row = rows[0]
    assert row.size_anomaly_confidence == VOLUME_LESS_SIZE_CONFIDENCE
    assert row.weighted_score == size_only_score(VOLUME_LESS_SIZE_CONFIDENCE) == Decimal("0.120")
    assert (row.should_alert, row.delivery_disposition) == (False, "below_threshold")
    assert channel_states(row) is None
    assert boundaries.discord.requests == [] and boundaries.telegram.requests == []


@story("OPS-02.AC-1", "OPS-02.AC-2", "ASSESS-03.AC-1", "ASSESS-03.AC-2")
async def test_live_alerts_reach_each_channel_once_per_wallet_and_market(
    story_app: StoryAppFactory, boundaries: Boundaries
) -> None:
    trade = make_sample_trade_event()
    boundaries.seed_history()
    boundaries.pacer.pause()
    async with story_app(alerting_settings()) as app:
        await prepare(app, stamped_volume_market(trade))
        await publish_and_process(app, trade, 9)
        await publish_and_process(app, trade, 10)
        rows = await assessment_rows(app.backends)
        dedup = await redis_keys(app.backends, "alert:dedup:*")

    assert len(boundaries.discord.requests) == 1
    assert len(boundaries.telegram.requests) == 1
    assert TELEGRAM_SECRET in str(boundaries.telegram.requests[0].url)
    assert [row.delivery_disposition for row in rows] == ["delivered", "duplicate"]
    assert channel_states(rows[0]) == {"discord": "delivered", "telegram": "delivered"}
    assert len(dedup) == 2


@story("OPS-02.AC-3", "ASSESS-03.AC-3")
async def test_a_failed_channel_stays_eligible_while_the_delivered_one_is_suppressed(
    story_app: StoryAppFactory, boundaries: Boundaries
) -> None:
    trade = make_sample_trade_event()
    boundaries.seed_history()
    boundaries.pacer.pause()
    boundaries.channel_failures[DISCORD_HOST] = httpx.Response(400, json={"message": "bad"})
    async with story_app(alerting_settings()) as app:
        await prepare(app, stamped_volume_market(trade))
        await publish_and_process(app, trade, 9)
        boundaries.channel_failures.clear()
        await publish_and_process(app, trade, 10)
        rows = await assessment_rows(app.backends)

    first, second = rows
    assert first.delivery_disposition == "partial_failure"
    assert channel_states(first) == {"discord": "failed", "telegram": "delivered"}
    assert len(boundaries.telegram.requests) == 1
    # Three rejected attempts (the channel's bounded retries), then the eligible re-delivery.
    assert len(boundaries.discord.requests) == 4
    assert second.delivery_disposition == "delivered"
    assert channel_states(second) == {"discord": "delivered", "telegram": "duplicate"}


@story("OPS-02.AC-4")
async def test_an_ambiguous_delivery_is_held_for_the_window_and_not_redelivered(
    story_app: StoryAppFactory, boundaries: Boundaries
) -> None:
    trade = make_sample_trade_event()
    boundaries.seed_history()
    boundaries.pacer.pause()
    boundaries.lost_responses.add(DISCORD_HOST)
    async with story_app(alerting_settings()) as app:
        await prepare(app, stamped_volume_market(trade))
        await publish_and_process(app, trade, 9)
        boundaries.lost_responses.clear()
        await publish_and_process(app, trade, 10)
        rows = await assessment_rows(app.backends)
        ambiguous = await redis_keys(app.backends, "alert:ambiguous:*")
        held_for = [await redis_ttl(app.backends, key) for key in ambiguous]

    first, second = rows
    # One payload reached Discord; its response was lost, so it is never posted again.
    assert len(boundaries.discord.requests) == 1
    assert len(boundaries.telegram.requests) == 1
    assert first.delivery_disposition == "partial_failure"
    assert channel_states(first) == {"discord": "ambiguous", "telegram": "delivered"}
    assert second.delivery_disposition == "ambiguous"
    assert channel_states(second) == {"discord": "ambiguous_timeout", "telegram": "duplicate"}
    assert ambiguous == [
        f"alert:ambiguous:discord:{trade.wallet_address.lower()}:{trade.market_id}".encode()
    ]
    assert all(0 < ttl <= AMBIGUITY_WINDOW_SECONDS for ttl in held_for), held_for


@story("OPS-03.AC-1", "OPS-03.AC-2", "API-09.AC-2")
async def test_an_assessment_insert_failure_still_delivers_and_surfaces_in_health(
    story_app: StoryAppFactory, boundaries: Boundaries
) -> None:
    trade = make_sample_trade_event()
    boundaries.seed_history()
    boundaries.pacer.pause()
    async with story_app(alerting_settings()) as app:
        await prepare(app, stamped_volume_market(trade))
        await drop_assessment_table(app.backends)
        await publish_and_process(app, trade, 9)
        health = await app.client.health()

    assert len(boundaries.discord.requests) == 1
    assert len(boundaries.telegram.requests) == 1
    assert health.status == 200
    last_error = health.json()["last_error"]
    assert last_error is not None
    assert "Failed to persist risk assessment" in last_error


FUNDER = "0x" + "d" * 40
FUNDING_BLOCK = 49_999_000  # inside the tracer's look-back from FakeEth's 50,000,000 head


def fund_wallet(boundaries: Boundaries, wallet: str) -> None:
    """One on-chain USDC transfer from ``FUNDER`` into ``wallet``, so a funding chain exists."""
    log = transfer_log(
        from_address=FUNDER,
        to_address=wallet,
        amount=5_000_000_000,
        tx_hash="0x" + "e" * 64,
        block_number=FUNDING_BLOCK,
    )
    boundaries.transfer_logs.add_transfer(USDC_BRIDGED, log)


# The wallet upsert fails before any tracing; a funding insert fails only after the chain is traced.
TRACED_BEFORE_FAILURE = {"wallet_profiles": False, "funding_transfers": True}


@story("OPS-03.AC-3")
@pytest.mark.parametrize("table", sorted(TRACED_BEFORE_FAILURE))
async def test_wallet_and_funding_persistence_failures_are_warnings_only(
    story_app: StoryAppFactory,
    boundaries: Boundaries,
    caplog: pytest.LogCaptureFixture,
    table: str,
) -> None:
    trade = make_sample_trade_event()
    boundaries.seed_history()
    boundaries.pacer.pause()
    fund_wallet(boundaries, trade.wallet_address)
    async with story_app(alerting_settings()) as app:
        await prepare(app, stamped_volume_market(trade))
        await drop_table(app.backends, table)
        with caplog.at_level(logging.WARNING, logger="polymarket_insider_tracker.pipeline"):
            await publish_and_process(app, trade, 9)
        health = await app.client.health()
        ready = await app.client.ready()
        rows = await assessment_rows(app.backends)

    warnings = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    assert any(m.startswith("Failed to persist wallet/funding data") for m in warnings), warnings
    assert any(table in m for m in warnings), warnings
    assert (boundaries.transfer_logs.queries != []) is TRACED_BEFORE_FAILURE[table]
    assert health.status == 200
    assert health.json()["status"] == "healthy"
    assert health.json()["last_error"] is None
    assert ready.status == 200
    assert [row.delivery_disposition for row in rows] == ["delivered"]
    assert rows[0].fresh_wallet_confidence == RAW_FRESH_WALLET_CONFIDENCE
    assert len(boundaries.discord.requests) == len(boundaries.telegram.requests) == 1
