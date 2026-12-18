"""Boundary outcomes on the v2 acquisition path, asserted through the poller.

These drive a real ``TradePoller`` configured at the official v2 endpoint over
``FakeV2TradesServer`` and check that the merged walk's outcomes map onto the existing boundary
semantics: an unproven bounded walk freezes the boundary and later records a loss event; a malformed
pagination envelope is a terminal source failure that never advances the boundary; and a first v2
cycle from an existing checkpoint resumes it rather than re-anchoring.
"""

from __future__ import annotations

import pytest
from fakeredis import FakeAsyncRedis

from polymarket_insider_tracker.config import PolymarketSettings
from polymarket_insider_tracker.ingestor._retry import MAX_RETRIES
from polymarket_insider_tracker.ingestor.observation_boundary import (
    BoundaryOrigin,
    LossReason,
    ObservationBoundary,
)
from polymarket_insider_tracker.ingestor.trade_poller import IngestionState, TradePoller
from tests.fakes import (
    FakeClock,
    FakeTradesServer,
    FakeV2TradesServer,
    invalid_json,
    make_test_settings,
    trade_row,
    v2_row,
)
from tests.fakes.redis_await import as_bytes
from tests.ingestor._poller_harness import (
    RecordingTradeCallback,
)
from tests.ingestor._poller_harness import (
    build_poller as _poller,
)

NOW = 1_788_983_720.0
T0 = int(NOW)
V2_TRADES_URL = "https://data-api.polymarket.com/v2/trades"


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock(NOW)


@pytest.fixture
def settings() -> PolymarketSettings:
    return make_test_settings(trades_url=V2_TRADES_URL).polymarket


@pytest.fixture
def callback() -> RecordingTradeCallback:
    return RecordingTradeCallback()


async def _anchored_poller(
    server: FakeV2TradesServer,
    clock: FakeClock,
    fake_redis: FakeAsyncRedis,
    settings: PolymarketSettings,
    callback: RecordingTradeCallback,
) -> TradePoller:
    """A poller that completed a first-start cycle over a single anchor row."""
    server.publish(v2_row(trade_row(timestamp=T0 - 1, transaction=1)))
    poller = _poller(server, clock, fake_redis, settings, callback)
    await poller.run_cycle()
    clock.advance(5)
    return poller


class TestV2BoundaryOutcomes:
    @pytest.mark.parametrize(
        "check",
        [
            "frozen_state",
            "frozen_time",
            "frozen_origin",
            "frozen_losses",
            "stored_time",
            "recorded_state",
            "recorded_origin",
            "loss_count",
            "reason",
            "from_time",
            "to_time",
        ],
    )
    async def test_unproven_bounded_walk_freezes_then_records_loss(
        self,
        clock: FakeClock,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
        callback: RecordingTradeCallback,
        check: str,
    ) -> None:
        # Arrange
        server = FakeV2TradesServer(clock=clock, page_size=1)
        poller = await _anchored_poller(server, clock, fake_redis, settings, callback)
        for offset in range(1, 22):
            server.publish(v2_row(trade_row(timestamp=T0 + offset, transaction=offset)))

        # Act
        await poller.run_cycle()
        frozen = poller.status
        stored_time = await as_bytes(
            fake_redis.hget(poller.boundary.checkpoint_key, "boundary_time")
        )
        clock.advance(600)
        await poller.run_cycle()
        recorded = poller.status

        # Assert
        checks = {
            "frozen_state": frozen.state is IngestionState.POSSIBLE_DATA_LOSS,
            "frozen_time": frozen.boundary_time == T0 - 1,
            "frozen_origin": frozen.boundary_origin is BoundaryOrigin.FIRST_START,
            "frozen_losses": frozen.loss_events == (),
            "stored_time": stored_time == str(T0 - 1).encode(),
            "recorded_state": recorded.state is IngestionState.RUNNING,
            "recorded_origin": recorded.boundary_origin is BoundaryOrigin.RE_ANCHORED,
            "loss_count": len(recorded.loss_events) == 1,
            "reason": bool(recorded.loss_events)
            and recorded.loss_events[0].reason is LossReason.HORIZON_EXPIRED,
            "from_time": bool(recorded.loss_events) and recorded.loss_events[0].from_time == T0 - 1,
            # The 20-page walk's oldest examined row is T0 + 2.
            "to_time": bool(recorded.loss_events) and recorded.loss_events[0].to_time == T0 + 2,
        }
        assert checks[check]

    @pytest.mark.parametrize("check", ["state", "error", "boundary", "delivered"])
    async def test_malformed_pagination_fails_without_advancing_the_boundary(
        self,
        clock: FakeClock,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
        callback: RecordingTradeCallback,
        check: str,
    ) -> None:
        # Arrange
        server = FakeV2TradesServer(clock=clock, page_size=1)
        poller = _poller(server, clock, fake_redis, settings, callback)
        server.fail_next({"data": [], "pagination": {"next_cursor": 5, "has_more": True}})

        # Act
        await poller.run_cycle()
        status = poller.status

        # Assert
        checks = {
            "state": status.state is IngestionState.FAILED,
            "error": "incompatible-schema" in (status.last_error or ""),
            "boundary": status.boundary_time is None,
            "delivered": callback.trades == [],
        }
        assert checks[check]

    @pytest.mark.parametrize("check", ["origin", "time", "delivered"])
    async def test_first_v2_cycle_resumes_an_existing_checkpoint(
        self,
        clock: FakeClock,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
        callback: RecordingTradeCallback,
        check: str,
    ) -> None:
        # Arrange
        # PR #150 (v1->v2 source_id continuity) is merged: the official v1 and v2 endpoints share
        # one namespace, so a checkpoint written here resumes the first v2 cycle rather than
        # re-anchoring.
        server = FakeV2TradesServer(clock=clock, page_size=1)
        server.publish(v2_row(trade_row(timestamp=T0, transaction=2)))
        server.publish(v2_row(trade_row(timestamp=T0 - 61, transaction=1)))
        boundary = ObservationBoundary(
            fake_redis,
            trades_url=V2_TRADES_URL,
            coverage=settings.trades_coverage.value,
            horizon_seconds=600,
            clock=clock,
        )
        await boundary.advance(
            boundary_time=T0 - 1,
            origin=BoundaryOrigin.FIRST_START,
            last_request_end=T0 - 1,
            identities={},
        )
        poller = _poller(server, clock, fake_redis, settings, callback)

        # Act
        await poller.run_cycle()
        status = poller.status

        # Assert
        checks = {
            "origin": status.boundary_origin is BoundaryOrigin.PROVEN,
            "time": status.boundary_time == T0,
            "delivered": callback.timestamps() == [T0],
        }
        assert checks[check]


class TestExhaustedUnparseableParity:
    @pytest.mark.parametrize(
        "check",
        ["v1_state", "v1_error", "v1_boundary", "v2_state", "v2_error", "v2_boundary", "delivered"],
    )
    async def test_exhausted_unparseable_body_fails_identically_on_both_paths(
        self,
        clock: FakeClock,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
        callback: RecordingTradeCallback,
        check: str,
    ) -> None:
        """An unparseable 200 body retried to exhaustion is a terminal failure on both paths."""
        # Arrange
        v1_server = FakeTradesServer(clock=clock)
        v1_server.fail_next(invalid_json(), times=MAX_RETRIES + 1)
        v1_poller = TradePoller(
            callback,
            redis=fake_redis,
            settings=make_test_settings(trades_url="https://trades.invalid/trades").polymarket,
            http_client=v1_server.client(),
            clock=clock,
            sleeper=clock.sleep,
            random_source=lambda: 0.0,
        )
        # Act
        await v1_poller.run_cycle()
        v2_server = FakeV2TradesServer(clock=clock, page_size=1)
        for _ in range(MAX_RETRIES + 1):
            v2_server.fail_next_raw(b"<html>not json</html>")
        v2_poller = _poller(v2_server, clock, fake_redis, settings, callback)
        await v2_poller.run_cycle()

        # Assert
        checks = {
            "v1_state": v1_poller.status.state is IngestionState.FAILED,
            "v1_error": "incompatible-schema" in (v1_poller.status.last_error or ""),
            "v1_boundary": v1_poller.status.boundary_time is None,
            "v2_state": v2_poller.status.state is IngestionState.FAILED,
            "v2_error": "incompatible-schema" in (v2_poller.status.last_error or ""),
            "v2_boundary": v2_poller.status.boundary_time is None,
            "delivered": callback.trades == [],
        }
        assert checks[check]
