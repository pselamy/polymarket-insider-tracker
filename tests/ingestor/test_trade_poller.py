"""The trade poller: cycles, delivery, dedup, status, metrics, failure, and recovery behavior."""

from __future__ import annotations

import asyncio
import logging
import math
from collections.abc import Callable
from datetime import UTC, datetime

import httpx
import pytest
from fakeredis import FakeAsyncRedis, FakeServer
from prometheus_client import REGISTRY

from polymarket_insider_tracker.config import PolymarketSettings
from polymarket_insider_tracker.ingestor.models import MarketMetadata, Token, TradeEvent
from polymarket_insider_tracker.ingestor.observation_boundary import (
    BoundaryOrigin,
    Checkpoint,
    LossEvent,
    LossReason,
    ObservationBoundary,
)
from polymarket_insider_tracker.ingestor.trade_poller import (
    IngestionState,
    IngestionStatus,
    TradePoller,
)
from polymarket_insider_tracker.ingestor.trade_rows import RowDisposition
from tests.fakes import (
    FakeClock,
    FakeMetadataSync,
    FakeV2TradesServer,
    make_test_settings,
    non_list_body,
    server_error,
    synthetic_wallet,
    terminal,
    throttled,
    timeout,
    v2_row,
)
from tests.fakes import trade_row as _v1_trade_row
from tests.fakes.redis_await import as_bytes, scored_members, settled
from tests.fakes.trades import Fault, synthetic_transaction
from tests.ingestor._poller_harness import RedisDropsOnRequest, TradeProvider

NOW = 1_788_983_720.0
T0 = int(NOW)


def trade_row(
    *,
    timestamp: int,
    transaction: int = 0,
    wallet: int = 0,
    market: str = "0xmarket",
    asset: str = "asset-yes",
    side: str = "BUY",
    price: str | float = "0.5",
    size: str | float = "10",
    outcome: str | None = "Yes",
    outcome_index: int | None = 0,
) -> dict[str, object]:
    """Build one v2-shaped synthetic trade row for ``FakeV2TradesServer``."""
    return v2_row(
        _v1_trade_row(
            timestamp=timestamp,
            transaction=transaction,
            wallet=wallet,
            market=market,
            asset=asset,
            side=side,
            price=price,
            size=size,
            outcome=outcome,
            outcome_index=outcome_index,
        )
    )


class RecordingTradeCallback:
    """The downstream trade consumer; keeps every delivered event in order."""

    def __init__(self, failing: Exception | None = None) -> None:
        self.trades: list[TradeEvent] = []
        self.failing = failing

    async def __call__(self, trade: TradeEvent) -> None:
        self.trades.append(trade)
        if self.failing is not None:
            raise self.failing

    def timestamps(self) -> list[int]:
        return [int(trade.timestamp.timestamp()) for trade in self.trades]


class RecordingStateCallback:
    def __init__(self) -> None:
        self.states: list[IngestionState] = []

    def __call__(self, state: IngestionState) -> None:
        self.states.append(state)


def _metric(name: str, **labels: str) -> float:
    return REGISTRY.get_sample_value(name, labels) or 0.0


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock(NOW)


@pytest.fixture
def server(clock: FakeClock) -> FakeV2TradesServer:
    return FakeV2TradesServer(clock=clock)


@pytest.fixture
def settings() -> PolymarketSettings:
    return make_test_settings(trades_url="https://trades.invalid/trades").polymarket


@pytest.fixture
def callback() -> RecordingTradeCallback:
    return RecordingTradeCallback()


@pytest.fixture
def states() -> RecordingStateCallback:
    return RecordingStateCallback()


@pytest.fixture
async def anchored(
    server: FakeV2TradesServer,
    clock: FakeClock,
    fake_redis: FakeAsyncRedis,
    settings: PolymarketSettings,
    callback: RecordingTradeCallback,
    states: RecordingStateCallback,
) -> TradePoller:
    return await _anchored(server, clock, fake_redis, settings, callback, states=states)


def _poller(
    server: TradeProvider,
    clock: FakeClock,
    fake_redis: FakeAsyncRedis,
    settings: PolymarketSettings,
    callback: RecordingTradeCallback,
    *,
    states: RecordingStateCallback | None = None,
    metadata: FakeMetadataSync | None = None,
) -> TradePoller:
    return TradePoller(
        callback,
        redis=fake_redis,
        settings=settings,
        metadata=metadata,
        on_state_change=states,
        http_client=server.client(),
        clock=clock,
        sleeper=clock.sleep,
        random_source=lambda: 0.0,
    )


def _seed_history(server: FakeV2TradesServer, *, count: int = 5, newest: int = T0 - 1) -> None:
    for offset in range(count):
        server.publish(trade_row(timestamp=newest - offset * 60, transaction=offset, wallet=offset))


def _yes_no() -> FakeMetadataSync:
    """Cached metadata that can repair a missing outcome on ``0xmarket`` (No at 0, Yes at 1)."""
    metadata = FakeMetadataSync()
    metadata.markets["0xmarket"] = MarketMetadata(
        condition_id="0xmarket",
        question="Synthetic?",
        description="",
        tokens=(
            Token(token_id="asset-no", outcome="No"),
            Token(token_id="asset-yes", outcome="Yes"),
        ),
    )
    return metadata


def _publish_missing_outcome(
    server: FakeV2TradesServer, *, timestamp: int, transaction: int, market: str = "0xmarket"
) -> None:
    server.publish(
        trade_row(
            timestamp=timestamp,
            transaction=transaction,
            market=market,
            outcome=None,
            outcome_index=None,
        )
    )


async def _run_until(predicate: Callable[[], bool], *, timeout: float = 5.0) -> None:
    """Wait for a poller observable event on a wall-clock bound.

    The bound is denominated in loop wall time, not bare ``sleep(0)`` spins:
    poller progress is paced by real timer waits (``FakeClock.sleep``), so a
    spin budget can expire before the loop's timers fire under hosted load.
    Each iteration yields cooperatively, letting the real ``start()`` loop
    advance while this waiter watches its observable output.
    """
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while not predicate():
        if loop.time() >= deadline:
            raise AssertionError("condition was not reached")
        await asyncio.sleep(0.002)


class TestFirstStart:
    async def test_first_page_anchors_the_boundary_without_emission(
        self,
        server: FakeV2TradesServer,
        clock: FakeClock,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
        callback: RecordingTradeCallback,
        states: RecordingStateCallback,
    ) -> None:
        _seed_history(server, count=5)
        poller = _poller(server, clock, fake_redis, settings, callback, states=states)

        await poller.run_cycle()

        status = poller.status
        assert callback.trades == []
        assert status.state is IngestionState.RUNNING
        assert status.boundary_time == T0 - 1
        assert status.boundary_origin is BoundaryOrigin.FIRST_START
        assert status.counts[RowDisposition.ANCHOR_HISTORY.value] == 5
        assert status.counts[RowDisposition.EMITTED.value] == 0
        assert states.states == [IngestionState.STARTING, IngestionState.RUNNING]
        assert await fake_redis.zcard(poller.boundary.identities_key) == 5

    async def test_first_start_pads_history_beyond_the_horizon(
        self,
        server: FakeV2TradesServer,
        clock: FakeClock,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
        callback: RecordingTradeCallback,
    ) -> None:
        server.publish(trade_row(timestamp=T0 - 1, transaction=1))
        server.publish(trade_row(timestamp=T0 - 1 - 600, transaction=2))
        server.publish(trade_row(timestamp=T0 - 1 - 601, transaction=3))
        poller = _poller(server, clock, fake_redis, settings, callback)

        await poller.run_cycle()

        assert poller.status.counts[RowDisposition.ANCHOR_HISTORY.value] == 2
        assert poller.status.counts[RowDisposition.PADDING.value] == 1
        assert await fake_redis.zcard(poller.boundary.identities_key) == 2


class TestHealthyCycles:
    async def test_new_distinct_observations_are_delivered_oldest_first_exactly_once(
        self,
        server: FakeV2TradesServer,
        clock: FakeClock,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
        callback: RecordingTradeCallback,
    ) -> None:
        _seed_history(server, count=5)
        poller = _poller(server, clock, fake_redis, settings, callback)
        await poller.run_cycle()
        clock.advance(5)
        server.publish(trade_row(timestamp=T0 + 3, transaction=13, wallet=3))
        server.publish(trade_row(timestamp=T0 + 1, transaction=11, wallet=1))
        server.publish(trade_row(timestamp=T0 + 2, transaction=12, wallet=2))

        await poller.run_cycle()
        second = poller.status
        clock.advance(5)
        await poller.run_cycle()
        third = poller.status

        assert callback.timestamps() == [T0 + 1, T0 + 2, T0 + 3]
        assert [trade.wallet_address for trade in callback.trades] == [
            synthetic_wallet(1),
            synthetic_wallet(2),
            synthetic_wallet(3),
        ]
        assert second.counts[RowDisposition.EMITTED.value] == 3
        assert second.counts[RowDisposition.DUPLICATE.value] == 1
        assert second.boundary_time == T0 + 3
        assert second.boundary_origin is BoundaryOrigin.PROVEN
        assert third.counts[RowDisposition.EMITTED.value] == 3
        assert third.counts[RowDisposition.DUPLICATE.value] == 5
        assert len(callback.trades) == 3
        assert dict(poller.boundary.window) == {
            member.decode(): int(score)
            for member, score in await scored_members(fake_redis, poller.boundary.identities_key)
        }

    async def test_exact_repeats_are_suppressed_while_multi_wallet_rows_are_distinct(
        self,
        server: FakeV2TradesServer,
        anchored: TradePoller,
        callback: RecordingTradeCallback,
    ) -> None:
        poller = anchored
        taker = trade_row(timestamp=T0 + 1, transaction=7, wallet=1, side="BUY")
        maker = trade_row(timestamp=T0 + 1, transaction=7, wallet=2, side="SELL")
        server.publish(taker)
        server.publish(maker)
        server.publish(dict(taker))

        await poller.run_cycle()

        assert sorted(trade.wallet_address for trade in callback.trades) == [
            synthetic_wallet(1),
            synthetic_wallet(2),
        ]
        assert {trade.trade_id for trade in callback.trades} == {taker["transaction_hash"]}
        assert poller.status.counts[RowDisposition.EMITTED.value] == 2
        assert poller.status.counts[RowDisposition.DUPLICATE.value] == 2

    async def test_rows_newer_than_the_cutoff_are_deferred_then_reacquired(
        self,
        server: FakeV2TradesServer,
        clock: FakeClock,
        anchored: TradePoller,
        callback: RecordingTradeCallback,
    ) -> None:
        poller = anchored
        server.publish(trade_row(timestamp=T0 + 5, transaction=5))
        server.publish(trade_row(timestamp=T0 + 9, transaction=9))

        await poller.run_cycle()
        deferred = poller.status
        clock.advance(5)
        await poller.run_cycle()

        assert deferred.counts[RowDisposition.DEFERRED_FUTURE_CYCLE.value] == 1
        assert deferred.boundary_time == T0 + 5
        assert deferred.latest_seen_at == datetime.fromtimestamp(T0 + 9, tz=UTC)
        assert deferred.last_trade_at == datetime.fromtimestamp(T0 + 5, tz=UTC)
        assert callback.timestamps() == [T0 + 5, T0 + 9]
        assert poller.status.boundary_time == T0 + 9

    async def test_missing_outcome_is_repaired_from_cached_metadata_or_reported_unknown(
        self,
        server: FakeV2TradesServer,
        clock: FakeClock,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
        callback: RecordingTradeCallback,
    ) -> None:
        poller = await _anchored(server, clock, fake_redis, settings, callback, metadata=_yes_no())
        _publish_missing_outcome(server, timestamp=T0 + 1, transaction=1)
        _publish_missing_outcome(server, timestamp=T0 + 2, transaction=2, market="0xunknown")
        server.publish(trade_row(timestamp=T0 + 3, transaction=3))

        await poller.run_cycle()

        assert [(trade.outcome, trade.outcome_index) for trade in callback.trades] == [
            ("Yes", 1),
            ("", 0),
            ("Yes", 0),
        ]
        assert poller.status.outcome_counts == {"provided": 5, "repaired": 1, "unknown": 1}

    async def test_callback_errors_are_counted_and_do_not_stop_the_cycle(
        self,
        server: FakeV2TradesServer,
        clock: FakeClock,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        callback = RecordingTradeCallback(failing=RuntimeError("downstream exploded"))
        poller = await _anchored(server, clock, fake_redis, settings, callback)
        server.publish(trade_row(timestamp=T0 + 1, transaction=1))
        server.publish(trade_row(timestamp=T0 + 2, transaction=2))

        with caplog.at_level(logging.ERROR):
            await poller.run_cycle()

        assert len(callback.trades) == 2
        assert poller.status.counts["callback_errors"] == 2
        assert poller.status.state is IngestionState.RUNNING
        assert poller.status.boundary_time == T0 + 2
        assert "downstream exploded" in caplog.text


class TestStatusAndMetrics:
    async def test_status_snapshot_reports_every_documented_field(
        self,
        server: FakeV2TradesServer,
        clock: FakeClock,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
        callback: RecordingTradeCallback,
    ) -> None:
        _seed_history(server, count=3, newest=T0 - 10)
        poller = _poller(server, clock, fake_redis, settings, callback)
        initial = poller.status
        await poller.run_cycle()
        clock.advance(5)
        server.publish(trade_row(timestamp=T0 + 4, transaction=4))
        await poller.run_cycle()

        status = poller.status

        assert isinstance(status, IngestionStatus)
        assert initial.state is IngestionState.STOPPED
        assert initial.boundary_time is None
        assert initial.last_success_at is None
        assert initial.provider_lag_seconds is None
        assert status.state is IngestionState.RUNNING
        assert status.coverage == "all"
        assert status.boundary_time == T0 + 4
        assert status.boundary_origin is BoundaryOrigin.PROVEN
        assert status.last_acquisition_at == datetime.fromtimestamp(T0 + 5, tz=UTC)
        assert status.last_success_at == datetime.fromtimestamp(T0 + 5, tz=UTC)
        assert status.last_trade_at == datetime.fromtimestamp(T0 + 4, tz=UTC)
        assert status.latest_seen_at == datetime.fromtimestamp(T0 + 4, tz=UTC)
        assert status.provider_lag_seconds is not None
        assert math.isclose(status.provider_lag_seconds, 1.0, rel_tol=1e-6)
        assert status.processing_lag_seconds >= 0.0
        assert status.consecutive_failures == 0
        assert status.last_error is None
        assert set(status.counts) == {disposition.value for disposition in RowDisposition} | {
            "polls",
            "recovery_pages",
            "empty_responses",
            "retries",
            "callback_errors",
        }
        assert status.counts["polls"] == 2
        assert status.counts["recovery_pages"] == 0
        assert status.outcome_counts == {"provided": 7, "repaired": 0, "unknown": 0}
        assert status.page_rows == 4
        assert status.page_span_seconds == 4 + 10 + 120
        assert status.loss_events == ()
        assert status.requests_last_10s == 2

    async def test_metrics_mirror_state_rows_boundary_and_requests(
        self,
        server: FakeV2TradesServer,
        clock: FakeClock,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
        callback: RecordingTradeCallback,
    ) -> None:
        emitted_before = _metric("polymarket_ingest_rows_total", disposition="emitted")
        success_before = _metric("polymarket_ingest_requests_total", outcome="success")
        poller = await _anchored(server, clock, fake_redis, settings, callback)
        server.publish(trade_row(timestamp=T0 + 1, transaction=1))
        await poller.run_cycle()

        assert _metric("polymarket_ingest_state") == 2.0
        assert _metric("polymarket_ingest_rows_total", disposition="emitted") - emitted_before == 1
        assert _metric("polymarket_ingest_requests_total", outcome="success") - success_before == 2
        assert _metric("polymarket_ingest_boundary_timestamp_seconds") == float(T0 + 1)
        assert math.isclose(_metric("polymarket_ingest_provider_lag_seconds"), 4.0, rel_tol=1e-6)
        assert _metric("polymarket_ingest_page_span_seconds") == 62.0
        assert _metric("polymarket_ingest_request_duration_seconds_count") >= 2


class TestLifecycle:
    async def test_start_runs_cycles_on_the_poll_cadence_until_stopped(
        self,
        server: FakeV2TradesServer,
        clock: FakeClock,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
        callback: RecordingTradeCallback,
        states: RecordingStateCallback,
    ) -> None:
        _seed_history(server, count=2)
        poller = _poller(server, clock, fake_redis, settings, callback, states=states)

        task = asyncio.create_task(poller.start())
        await _run_until(lambda: len(server.requests) >= 3)
        await poller.stop()
        await asyncio.wait_for(task, timeout=1.0)

        assert [request.at for request in server.requests][:3] == [NOW, NOW + 5, NOW + 10]
        assert states.states[:2] == [IngestionState.STARTING, IngestionState.RUNNING]
        assert states.states[-1] is IngestionState.STOPPED
        assert poller.state is IngestionState.STOPPED

    async def test_stop_before_start_is_a_no_op(
        self,
        server: FakeV2TradesServer,
        clock: FakeClock,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
        callback: RecordingTradeCallback,
    ) -> None:
        poller = _poller(server, clock, fake_redis, settings, callback)

        await poller.stop()

        assert poller.state is IngestionState.STOPPED
        assert server.requests == []


class StoppingCallback(RecordingTradeCallback):
    """A consumer that asks the poller to stop while its first delivery is in progress."""

    def __init__(self) -> None:
        super().__init__()
        self.poller: TradePoller | None = None

    async def __call__(self, trade: TradeEvent) -> None:
        await super().__call__(trade)
        assert self.poller is not None
        await self.poller.stop()


class InterruptedCallback(RecordingTradeCallback):
    """A consumer whose process is cancelled right after it has taken the first delivery."""

    async def __call__(self, trade: TradeEvent) -> None:
        await super().__call__(trade)
        if len(self.trades) == 1:
            raise asyncio.CancelledError


async def _saturated(
    server: FakeV2TradesServer,
    clock: FakeClock,
    fake_redis: FakeAsyncRedis,
    settings: PolymarketSettings,
    callback: RecordingTradeCallback,
    *,
    states: RecordingStateCallback | None = None,
) -> TradePoller:
    """An anchored poller whose 20-page v2 walk (page_size=1) cannot reach the anchor."""
    server.page_size = 1
    poller = await _anchored(server, clock, fake_redis, settings, callback, states=states)
    for offset in range(1, 5):
        server.publish(trade_row(timestamp=T0 + offset, transaction=offset))
    for transaction in range(5, 22):
        server.publish(trade_row(timestamp=T0 + 5, transaction=transaction))
    return poller


async def _anchored(
    server: FakeV2TradesServer,
    clock: FakeClock,
    fake_redis: FakeAsyncRedis,
    settings: PolymarketSettings,
    callback: RecordingTradeCallback,
    *,
    states: RecordingStateCallback | None = None,
    metadata: FakeMetadataSync | None = None,
) -> TradePoller:
    """A poller that has completed its first-start cycle over two rows of history."""
    _seed_history(server, count=2)
    poller = _poller(
        server, clock, fake_redis, settings, callback, states=states, metadata=metadata
    )
    await poller.run_cycle()
    clock.advance(5)
    return poller


class TestTransientFailures:
    @pytest.mark.parametrize(
        ("fault", "fragment"),
        [
            (throttled("1"), "HTTP 429"),
            (server_error(503), "HTTP 503"),
            (timeout(), "timeout"),
        ],
    )
    async def test_exhausted_retries_degrade_and_the_next_success_recovers(
        self,
        server: FakeV2TradesServer,
        clock: FakeClock,
        anchored: TradePoller,
        callback: RecordingTradeCallback,
        states: RecordingStateCallback,
        fault: Fault,
        fragment: str,
    ) -> None:
        poller = anchored
        server.fail_next(fault, times=5)

        await poller.run_cycle()
        degraded = poller.status
        clock.advance(5)
        server.publish(trade_row(timestamp=T0 + 6, transaction=6))
        await poller.run_cycle()

        assert degraded.state is IngestionState.DEGRADED
        assert degraded.consecutive_failures == 1
        assert degraded.last_error is not None
        assert fragment in degraded.last_error
        assert "?" not in degraded.last_error
        assert degraded.counts["retries"] == 4
        assert degraded.boundary_time == T0 - 1
        assert poller.status.state is IngestionState.RUNNING
        assert poller.status.consecutive_failures == 0
        assert poller.status.last_error is None
        assert callback.timestamps() == [T0 + 6]
        assert states.states[-2:] == [IngestionState.DEGRADED, IngestionState.RUNNING]

    async def test_a_recovered_retry_within_the_budget_never_degrades(
        self,
        server: FakeV2TradesServer,
        clock: FakeClock,
        anchored: TradePoller,
        callback: RecordingTradeCallback,
    ) -> None:
        poller = anchored
        server.fail_next(throttled("2"), times=2)
        server.publish(trade_row(timestamp=T0 + 1, transaction=1))

        await poller.run_cycle()

        assert poller.status.state is IngestionState.RUNNING
        assert poller.status.counts["retries"] == 2
        assert callback.timestamps() == [T0 + 1]
        assert clock.sleeps[-2:] == [2.0, 2.0]


class TestTerminalFailures:
    @pytest.mark.parametrize(
        ("fault", "fragment"),
        [
            (terminal(401), "HTTP 401"),
            (terminal(404), "HTTP 404"),
            (non_list_body(), "incompatible-schema"),
        ],
    )
    async def test_terminal_responses_fail_the_poller_with_a_redacted_error(
        self,
        server: FakeV2TradesServer,
        clock: FakeClock,
        anchored: TradePoller,
        callback: RecordingTradeCallback,
        states: RecordingStateCallback,
        fault: Fault,
        fragment: str,
    ) -> None:
        poller = anchored
        server.fail_next(fault)
        requests_before = len(server.requests)

        await poller.run_cycle()
        clock.advance(5)
        await poller.run_cycle()

        status = poller.status
        assert status.state is IngestionState.FAILED
        assert status.last_error is not None
        assert fragment in status.last_error
        assert "trades.invalid" in status.last_error
        assert "***path***" in status.last_error
        assert "?" not in status.last_error
        assert len(server.requests) == requests_before + 1
        assert states.states[-1] is IngestionState.FAILED
        assert callback.trades == []

    async def test_start_returns_once_the_poller_has_failed(
        self,
        server: FakeV2TradesServer,
        clock: FakeClock,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
        callback: RecordingTradeCallback,
    ) -> None:
        _seed_history(server, count=2)
        server.fail_next(terminal(403))
        poller = _poller(server, clock, fake_redis, settings, callback)

        await asyncio.wait_for(poller.start(), timeout=1.0)

        assert poller.state is IngestionState.FAILED
        assert poller.status.last_error is not None
        assert "HTTP 403" in poller.status.last_error
        assert len(server.requests) == 1


async def _setup_recovery_placeholder_walk(
    server: FakeV2TradesServer,
    clock: FakeClock,
    fake_redis: FakeAsyncRedis,
    settings: PolymarketSettings,
    callback: RecordingTradeCallback,
) -> tuple[TradePoller, int, int]:
    server.page_size = 2
    poller = await _anchored(server, clock, fake_redis, settings, callback)
    unknown_before = poller.status.outcome_counts["unknown"]
    requests_before = len(server.requests)
    server.publish(trade_row(timestamp=T0 + 1, transaction=1, outcome="No", outcome_index=999))
    server.publish(trade_row(timestamp=T0 + 2, transaction=2))
    server.publish(trade_row(timestamp=T0 + 1, transaction=1, outcome="No", outcome_index=1))
    return poller, unknown_before, requests_before


class TestRowQuality:
    async def test_recovery_placeholder_cannot_replace_a_complete_primary_outcome(
        self,
        server: FakeV2TradesServer,
        clock: FakeClock,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
        callback: RecordingTradeCallback,
    ) -> None:
        poller, unknown_before, _ = await _setup_recovery_placeholder_walk(
            server, clock, fake_redis, settings, callback
        )

        await poller.run_cycle()

        assert poller.status.counts["recovery_pages"] == 0
        recovered = [t for t in callback.trades if t.trade_id == synthetic_transaction(1)]
        assert [(t.outcome, t.outcome_index) for t in recovered] == [("No", 1)]
        assert poller.status.outcome_counts["unknown"] - unknown_before == 1

    async def test_recovery_placeholder_walk_fetches_three_cursor_pages(
        self,
        server: FakeV2TradesServer,
        clock: FakeClock,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
        callback: RecordingTradeCallback,
    ) -> None:
        poller, _, requests_before = await _setup_recovery_placeholder_walk(
            server, clock, fake_redis, settings, callback
        )

        await poller.run_cycle()

        assert len(server.requests) == requests_before + 3

    async def test_recovery_placeholder_walk_issues_exact_final_cursor(
        self,
        server: FakeV2TradesServer,
        clock: FakeClock,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
        callback: RecordingTradeCallback,
    ) -> None:
        poller, _, _ = await _setup_recovery_placeholder_walk(
            server, clock, fake_redis, settings, callback
        )

        await poller.run_cycle()

        assert server.requests[-1].params["cursor"] == "cursor-4"

    async def test_invalid_rows_are_counted_per_field_while_valid_rows_flow(
        self,
        server: FakeV2TradesServer,
        clock: FakeClock,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
        callback: RecordingTradeCallback,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        poller = await _anchored(server, clock, fake_redis, settings, callback)
        missing_wallet = trade_row(timestamp=T0 + 1, transaction=1, wallet=7)
        del missing_wallet["proxy_wallet"]
        bad_side = trade_row(timestamp=T0 + 2, transaction=2, wallet=8, side="HOLD")
        server.publish(missing_wallet)
        server.publish(bad_side)
        server.publish("not an object")
        server.publish(trade_row(timestamp=T0 + 3, transaction=3))
        server.publish(trade_row(timestamp=T0 + 4, transaction=4))

        with caplog.at_level(logging.WARNING):
            await poller.run_cycle()

        counts = poller.status.counts
        assert counts[RowDisposition.INVALID_PROXY_WALLET.value] == 1
        assert counts[RowDisposition.INVALID_SIDE.value] == 1
        assert counts[RowDisposition.INVALID_SCHEMA.value] == 1
        assert counts[RowDisposition.EMITTED.value] == 2
        assert callback.timestamps() == [T0 + 3, T0 + 4]
        assert poller.status.page_rows == 7
        assert poller.status.state is IngestionState.RUNNING
        assert "invalid trade row" in caplog.text
        assert synthetic_wallet(7) not in caplog.text
        assert synthetic_wallet(8) not in caplog.text

    async def test_out_of_order_and_equal_second_rows_are_delivered_once_in_order(
        self,
        server: FakeV2TradesServer,
        clock: FakeClock,
        anchored: TradePoller,
        callback: RecordingTradeCallback,
    ) -> None:
        poller = anchored
        server.publish(trade_row(timestamp=T0 + 2, transaction=22, wallet=2))
        server.publish(trade_row(timestamp=T0 + 1, transaction=11, wallet=1))
        server.publish(trade_row(timestamp=T0 + 2, transaction=21, wallet=3))
        server.publish(trade_row(timestamp=T0 + 1, transaction=12, wallet=4))

        await poller.run_cycle()
        clock.advance(5)
        await poller.run_cycle()

        assert callback.timestamps() == [T0 + 1, T0 + 1, T0 + 2, T0 + 2]
        assert len({trade.trade_id for trade in callback.trades}) == 4
        assert poller.status.counts[RowDisposition.EMITTED.value] == 4
        assert poller.status.boundary_time == T0 + 2

    async def test_empty_response_updates_reachability_without_emission(
        self,
        server: FakeV2TradesServer,
        clock: FakeClock,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
        callback: RecordingTradeCallback,
    ) -> None:
        poller = _poller(server, clock, fake_redis, settings, callback)

        await poller.run_cycle()

        status = poller.status
        assert status.state is IngestionState.RUNNING
        assert status.counts["empty_responses"] == 1
        assert status.last_success_at == datetime.fromtimestamp(T0, tz=UTC)
        assert status.last_trade_at is None
        assert status.boundary_time is None
        assert status.page_rows == 0
        assert callback.trades == []


class TestRestart:
    async def test_failed_reanchor_is_retried_without_replaying_history(
        self,
        server: FakeV2TradesServer,
        clock: FakeClock,
        settings: PolymarketSettings,
    ) -> None:
        redis_server = FakeServer()
        fake_redis = FakeAsyncRedis(server=redis_server)
        original = await _anchored(server, clock, fake_redis, settings, RecordingTradeCallback())
        await original.stop()
        clock.advance(700)
        server.publish(trade_row(timestamp=T0 + 650, transaction=650))
        callback = RecordingTradeCallback()
        restarted = _poller(
            RedisDropsOnRequest(server, redis_server), clock, fake_redis, settings, callback
        )

        await restarted.run_cycle()

        assert not redis_server.connected
        assert restarted.status.state is IngestionState.DEGRADED
        assert restarted.status.loss_events == ()
        assert callback.trades == []
        redis_server.connected = True
        await restarted.run_cycle()

        assert IngestionState(restarted.status.state) is IngestionState.RUNNING
        assert restarted.status.boundary_origin is BoundaryOrigin.RE_ANCHORED
        assert len(restarted.status.loss_events) == 1
        assert callback.trades == []
        await fake_redis.aclose()

    async def test_restart_inside_the_horizon_delivers_only_missed_observations(
        self,
        server: FakeV2TradesServer,
        clock: FakeClock,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
    ) -> None:
        first_run = RecordingTradeCallback()
        poller = await _anchored(server, clock, fake_redis, settings, first_run)
        server.publish(trade_row(timestamp=T0 + 1, transaction=1))
        server.publish(trade_row(timestamp=T0 + 2, transaction=2))
        await poller.run_cycle()
        await poller.stop()
        clock.advance(120)
        server.publish(trade_row(timestamp=T0 + 100, transaction=3))
        server.publish(trade_row(timestamp=T0 + 101, transaction=4))
        second_run = RecordingTradeCallback()
        restarted = _poller(server, clock, fake_redis, settings, second_run)

        await restarted.run_cycle()

        assert first_run.timestamps() == [T0 + 1, T0 + 2]
        assert second_run.timestamps() == [T0 + 100, T0 + 101]
        assert restarted.status.counts[RowDisposition.DUPLICATE.value] == 3
        assert restarted.status.boundary_time == T0 + 101
        assert restarted.status.boundary_origin is BoundaryOrigin.PROVEN
        assert restarted.status.loss_events == ()

    async def test_restart_beyond_the_horizon_records_loss_and_re_anchors_silently(
        self,
        server: FakeV2TradesServer,
        clock: FakeClock,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
    ) -> None:
        loss_before = _metric(
            "polymarket_ingest_loss_events_total", reason="restart-beyond-horizon"
        )
        poller = await _anchored(server, clock, fake_redis, settings, RecordingTradeCallback())
        await poller.stop()
        clock.advance(700)
        for offset in range(5):
            server.publish(trade_row(timestamp=T0 + 650 + offset, transaction=10 + offset))
        callback = RecordingTradeCallback()
        restarted = _poller(server, clock, fake_redis, settings, callback)

        await restarted.run_cycle()

        status = restarted.status
        assert callback.trades == []
        assert status.state is IngestionState.RUNNING
        assert status.boundary_time == T0 + 654
        assert status.boundary_origin is BoundaryOrigin.RE_ANCHORED
        assert status.counts[RowDisposition.ANCHOR_HISTORY.value] == 5
        assert status.counts[RowDisposition.PADDING.value] == 2
        assert status.loss_events == (
            LossEvent(
                from_time=T0 - 1,
                to_time=T0 + 654,
                reason=LossReason.RESTART_BEYOND_HORIZON,
                detected_at=T0 + 705,
                recorded_at=T0 + 705,
                pages_examined=1,
            ),
        )
        assert await settled(fake_redis.llen(restarted.boundary.loss_events_key)) == 1
        assert (
            _metric("polymarket_ingest_loss_events_total", reason="restart-beyond-horizon")
            - loss_before
            == 1
        )


class TestSaturation:
    async def test_recovery_rows_are_repaired_and_counted(
        self,
        server: FakeV2TradesServer,
        clock: FakeClock,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
        callback: RecordingTradeCallback,
    ) -> None:
        server.page_size = 2
        poller = await _anchored(server, clock, fake_redis, settings, callback, metadata=_yes_no())
        _publish_missing_outcome(server, timestamp=T0 + 1, transaction=1)
        server.publish(trade_row(timestamp=T0 + 2, transaction=2))
        server.publish(trade_row(timestamp=T0 + 3, transaction=3))

        await poller.run_cycle()

        repaired = next(
            trade for trade in callback.trades if int(trade.timestamp.timestamp()) == T0 + 1
        )
        assert (repaired.outcome, repaired.outcome_index) == ("Yes", 1)
        assert poller.status.outcome_counts["repaired"] == 1

    async def test_recovery_page_proves_a_saturated_primary_page(
        self,
        server: FakeV2TradesServer,
        clock: FakeClock,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
        callback: RecordingTradeCallback,
    ) -> None:
        server.page_size = 2
        poller = await _anchored(server, clock, fake_redis, settings, callback)
        server.publish(trade_row(timestamp=T0 + 1, transaction=1))
        server.publish(trade_row(timestamp=T0 + 2, transaction=2))
        requests_before = len(server.requests)

        await poller.run_cycle()

        status = poller.status
        assert callback.timestamps() == [T0 + 1, T0 + 2]
        assert status.state is IngestionState.RUNNING
        assert status.boundary_time == T0 + 2
        assert status.counts["recovery_pages"] == 0
        assert len(server.requests) == requests_before + 2
        assert server.requests[-1].params["cursor"] == "cursor-2"
        assert status.loss_events == ()

    async def test_unproven_pages_freeze_the_boundary_and_keep_flowing_provisionally(
        self,
        server: FakeV2TradesServer,
        clock: FakeClock,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
        callback: RecordingTradeCallback,
        states: RecordingStateCallback,
    ) -> None:
        poller = await _saturated(server, clock, fake_redis, settings, callback, states=states)

        await poller.run_cycle()
        frozen = poller.status
        clock.advance(5)
        server.publish(trade_row(timestamp=T0 + 6, transaction=22))
        await poller.run_cycle()
        continued = poller.status

        assert frozen.state is IngestionState.POSSIBLE_DATA_LOSS
        assert frozen.boundary_time == T0 - 1
        assert frozen.boundary_origin is BoundaryOrigin.FIRST_START
        assert frozen.counts["recovery_pages"] == 1
        assert frozen.loss_events == ()
        expected_first = [T0 + 2, T0 + 3, T0 + 4, *([T0 + 5] * 17)]
        assert callback.timestamps()[:20] == expected_first
        assert (
            await as_bytes(fake_redis.hget(poller.boundary.checkpoint_key, "boundary_time"))
            == str(T0 - 1).encode()
        )
        assert continued.state is IngestionState.POSSIBLE_DATA_LOSS
        assert continued.boundary_time == T0 - 1
        assert continued.counts["recovery_pages"] == 2
        assert callback.timestamps() == [*expected_first, T0 + 6]
        assert continued.last_trade_at == datetime.fromtimestamp(T0 + 6, tz=UTC)
        assert states.states[-1] is IngestionState.POSSIBLE_DATA_LOSS

    async def test_a_later_page_proving_the_frozen_boundary_closes_the_gap_without_loss(
        self,
        server: FakeV2TradesServer,
        clock: FakeClock,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
        callback: RecordingTradeCallback,
    ) -> None:
        poller = await _saturated(server, clock, fake_redis, settings, callback)
        await poller.run_cycle()
        assert poller.state is IngestionState.POSSIBLE_DATA_LOSS
        clock.advance(5)
        server.page_size = 100

        await poller.run_cycle()

        status = poller.status
        assert status.state is IngestionState.RUNNING
        assert status.boundary_time == T0 + 5
        assert status.boundary_origin is BoundaryOrigin.PROVEN
        assert status.loss_events == ()
        assert callback.timestamps() == [T0 + 2, T0 + 3, T0 + 4, *([T0 + 5] * 17), T0 + 1]

    async def test_horizon_expiry_records_the_gap_and_re_anchors(
        self,
        server: FakeV2TradesServer,
        clock: FakeClock,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
        callback: RecordingTradeCallback,
        states: RecordingStateCallback,
    ) -> None:
        loss_before = _metric("polymarket_ingest_loss_events_total", reason="horizon-expired")
        poller = await _saturated(server, clock, fake_redis, settings, callback, states=states)
        await poller.run_cycle()
        clock.advance(5)
        server.publish(trade_row(timestamp=T0 + 6, transaction=22))
        await poller.run_cycle()
        clock.advance(600)

        await poller.run_cycle()

        status = poller.status
        assert status.state is IngestionState.RUNNING
        assert status.boundary_time == T0 + 6
        assert status.boundary_origin is BoundaryOrigin.RE_ANCHORED
        assert status.loss_events == (
            LossEvent(
                from_time=T0 - 1,
                to_time=T0 + 2,
                reason=LossReason.HORIZON_EXPIRED,
                detected_at=T0 + 5,
                recorded_at=T0 + 615,
                pages_examined=6,
            ),
        )
        assert (
            await as_bytes(fake_redis.hget(poller.boundary.checkpoint_key, "boundary_time"))
            == str(T0 + 6).encode()
        )
        assert (
            _metric("polymarket_ingest_loss_events_total", reason="horizon-expired") - loss_before
            == 1
        )
        assert states.states[-2:] == [IngestionState.POSSIBLE_DATA_LOSS, IngestionState.RUNNING]

    async def test_missing_retained_identity_is_a_continuity_mismatch(
        self,
        server: FakeV2TradesServer,
        clock: FakeClock,
        anchored: TradePoller,
        callback: RecordingTradeCallback,
    ) -> None:
        poller = anchored
        retained = trade_row(timestamp=T0 + 1, transaction=31)
        server.publish(retained)
        server.publish(trade_row(timestamp=T0 + 2, transaction=32))
        await poller.run_cycle()
        clock.advance(5)
        assert server.retract(str(retained["transaction_hash"])) == 1
        server.publish(trade_row(timestamp=T0 + 7, transaction=7))

        await poller.run_cycle()
        mismatch = poller.status
        clock.advance(600)
        await poller.run_cycle()

        assert mismatch.state is IngestionState.POSSIBLE_DATA_LOSS
        assert mismatch.boundary_time == T0 + 2
        assert callback.timestamps() == [T0 + 1, T0 + 2, T0 + 7]
        assert poller.status.state is IngestionState.RUNNING
        assert poller.status.loss_events[0].reason is LossReason.CONTINUITY_MISMATCH
        assert poller.status.loss_events[0].from_time == T0 + 2
        assert poller.status.loss_events[0].to_time == T0 - 61


async def _setup_pre_start_history_walk(
    server: FakeV2TradesServer,
    clock: FakeClock,
    fake_redis: FakeAsyncRedis,
    settings: PolymarketSettings,
    callback: RecordingTradeCallback,
) -> TradePoller:
    server.page_size = 2
    server.publish(trade_row(timestamp=T0 - 121, transaction=121))
    server.publish(trade_row(timestamp=T0 - 61, transaction=61))
    server.publish(trade_row(timestamp=T0 - 1, transaction=1))
    poller = _poller(server, clock, fake_redis, settings, callback)
    await poller.run_cycle()
    clock.advance(5)
    server.publish(trade_row(timestamp=T0 + 1, transaction=2))
    return poller


class TestPreStartHistory:
    async def test_sparse_window_does_not_hide_a_late_unseen_post_start_row(
        self,
        server: FakeV2TradesServer,
        clock: FakeClock,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
        callback: RecordingTradeCallback,
    ) -> None:
        server.publish(trade_row(timestamp=T0 - 2, transaction=0))
        server.publish(trade_row(timestamp=T0 - 1, transaction=1))
        poller = _poller(server, clock, fake_redis, settings, callback)
        await poller.run_cycle()
        clock.advance(655)
        server.publish(trade_row(timestamp=T0 + 650, transaction=650))
        await poller.run_cycle()
        server.publish(trade_row(timestamp=T0 + 620, transaction=620))

        await poller.run_cycle()

        assert callback.timestamps() == [T0 + 650, T0 + 620]

    async def test_recovery_page_never_replays_history_older_than_the_anchor(
        self,
        server: FakeV2TradesServer,
        clock: FakeClock,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
        callback: RecordingTradeCallback,
    ) -> None:
        """Rows inside the horizon but deeper than the first page are pre-start history."""
        server.page_size = 2
        server.publish(trade_row(timestamp=T0 - 121, transaction=121))
        server.publish(trade_row(timestamp=T0 - 61, transaction=61))
        server.publish(trade_row(timestamp=T0 - 1, transaction=1))
        poller = _poller(server, clock, fake_redis, settings, callback)
        await poller.run_cycle()
        assert poller.status.counts[RowDisposition.ANCHOR_HISTORY.value] == 2
        clock.advance(5)
        server.publish(trade_row(timestamp=T0 + 1, transaction=2))

        await poller.run_cycle()

        status = poller.status
        assert callback.timestamps() == [T0 + 1]
        assert status.state is IngestionState.RUNNING
        assert status.boundary_time == T0 + 1
        assert status.counts["recovery_pages"] == 0
        assert status.counts[RowDisposition.PADDING.value] == 2
        assert status.counts[RowDisposition.EMITTED.value] == 1

    async def test_pre_start_history_walk_fetches_two_pages_after_anchor(
        self,
        server: FakeV2TradesServer,
        clock: FakeClock,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
        callback: RecordingTradeCallback,
    ) -> None:
        poller = await _setup_pre_start_history_walk(server, clock, fake_redis, settings, callback)

        await poller.run_cycle()

        assert len(server.requests) == 3

    async def test_pre_start_history_walk_issues_exact_second_page_cursor(
        self,
        server: FakeV2TradesServer,
        clock: FakeClock,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
        callback: RecordingTradeCallback,
    ) -> None:
        poller = await _setup_pre_start_history_walk(server, clock, fake_redis, settings, callback)

        await poller.run_cycle()

        assert server.requests[-1].params["cursor"] == "cursor-2"


class TestStopAndCrash:
    async def test_graceful_stop_mid_page_leaves_no_partial_checkpoint(
        self,
        server: FakeV2TradesServer,
        clock: FakeClock,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
    ) -> None:
        stopping = StoppingCallback()
        poller = await _anchored(server, clock, fake_redis, settings, stopping)
        stopping.poller = poller
        for offset in range(1, 4):
            server.publish(trade_row(timestamp=T0 + offset, transaction=offset))

        await poller.run_cycle()

        assert stopping.timestamps() == [T0 + 1]
        assert poller.status.counts[RowDisposition.EMITTED.value] == 1
        assert poller.status.boundary_time == T0 - 1
        assert (
            await as_bytes(fake_redis.hget(poller.boundary.checkpoint_key, "boundary_time"))
            == str(T0 - 1).encode()
        )
        assert poller.state is IngestionState.STOPPED

        resumed = RecordingTradeCallback()
        restarted = _poller(server, clock, fake_redis, settings, resumed)
        await restarted.run_cycle()

        assert resumed.timestamps() == [T0 + 2, T0 + 3]
        assert restarted.status.boundary_time == T0 + 3

    async def test_a_crash_after_delivery_re_delivers_at_most_that_observation(
        self,
        server: FakeV2TradesServer,
        clock: FakeClock,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
    ) -> None:
        interrupted = InterruptedCallback()
        poller = await _anchored(server, clock, fake_redis, settings, interrupted)
        for offset in range(1, 4):
            server.publish(trade_row(timestamp=T0 + offset, transaction=offset))

        with pytest.raises(asyncio.CancelledError):
            await poller.run_cycle()

        assert interrupted.timestamps() == [T0 + 1]
        assert await fake_redis.zcard(poller.boundary.identities_key) == 2

        resumed = RecordingTradeCallback()
        restarted = _poller(server, clock, fake_redis, settings, resumed)
        await restarted.run_cycle()

        assert resumed.timestamps() == [T0 + 1, T0 + 2, T0 + 3]
        assert restarted.status.boundary_time == T0 + 3


class RaisingStateCallback:
    """A state observer that always fails, to prove observer errors never stop acquisition."""

    def __init__(self) -> None:
        self.seen: list[IngestionState] = []

    def __call__(self, state: IngestionState) -> None:
        self.seen.append(state)
        raise RuntimeError("state observer exploded")


class UnreportedCheckpointBoundary(ObservationBoundary):
    """A boundary whose durable write succeeds but whose in-memory checkpoint reads as absent."""

    @property
    def checkpoint(self) -> Checkpoint | None:
        return None


class OwnedClientProbe(httpx.AsyncClient):
    """The client a poller builds for itself; records it so closing can be observed."""

    created: list[OwnedClientProbe] = []

    def __init__(self) -> None:
        super().__init__()
        self.created.append(self)


class TestLifecycleEdges:
    async def test_a_second_start_while_running_warns_and_leaves_the_loop_alone(
        self,
        server: FakeV2TradesServer,
        clock: FakeClock,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
        callback: RecordingTradeCallback,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        _seed_history(server, count=2)
        poller = _poller(server, clock, fake_redis, settings, callback)
        task = asyncio.create_task(poller.start())
        await _run_until(lambda: len(server.requests) >= 1)

        with caplog.at_level(logging.WARNING):
            await asyncio.wait_for(poller.start(), timeout=1.0)

        assert "Trade poller already running" in caplog.text
        assert poller.is_running
        assert not task.done()
        await poller.stop()
        await asyncio.wait_for(task, timeout=1.0)
        assert poller.state is IngestionState.STOPPED

    async def test_an_external_cancellation_propagates_and_still_stops_the_poller(
        self,
        server: FakeV2TradesServer,
        clock: FakeClock,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
        callback: RecordingTradeCallback,
    ) -> None:
        _seed_history(server, count=2)
        poller = _poller(server, clock, fake_redis, settings, callback)
        task = asyncio.create_task(poller.start())
        await _run_until(lambda: len(server.requests) >= 1)

        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

        assert not poller.is_running
        assert poller.state is IngestionState.STOPPED

    async def test_a_consumer_stopping_the_running_loop_ends_start_after_that_delivery(
        self,
        server: FakeV2TradesServer,
        clock: FakeClock,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
    ) -> None:
        stopping = StoppingCallback()
        _seed_history(server, count=2)
        poller = _poller(server, clock, fake_redis, settings, stopping)
        stopping.poller = poller
        task = asyncio.create_task(poller.start())
        await _run_until(lambda: len(server.requests) >= 1)
        for offset in range(1, 4):
            server.publish(trade_row(timestamp=T0 + offset, transaction=offset))

        await asyncio.wait_for(task, timeout=2.0)

        assert stopping.timestamps() == [T0 + 1]
        assert not poller.is_running
        assert poller.state is IngestionState.STOPPED

    async def test_stopping_a_never_started_poller_closes_the_client_it_created(
        self,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
        callback: RecordingTradeCallback,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        OwnedClientProbe.created = []
        monkeypatch.setattr(httpx, "AsyncClient", OwnedClientProbe)
        poller = TradePoller(callback, redis=fake_redis, settings=settings)
        (owned,) = OwnedClientProbe.created
        assert not owned.is_closed

        await poller.stop()

        assert owned.is_closed
        assert poller.state is IngestionState.STOPPED

    async def test_a_failing_state_observer_is_logged_and_never_stops_acquisition(
        self,
        server: FakeV2TradesServer,
        clock: FakeClock,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
        callback: RecordingTradeCallback,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        _seed_history(server, count=2)
        observer = RaisingStateCallback()
        poller = TradePoller(
            callback,
            redis=fake_redis,
            settings=settings,
            on_state_change=observer,
            http_client=server.client(),
            clock=clock,
            sleeper=clock.sleep,
            random_source=lambda: 0.0,
        )

        with caplog.at_level(logging.ERROR):
            await poller.run_cycle()

        assert observer.seen == [IngestionState.STARTING, IngestionState.RUNNING]
        assert caplog.text.count("ingestion state callback failed: state observer exploded") == 2
        assert poller.state is IngestionState.RUNNING
        assert poller.status.boundary_time == T0 - 1


class TestFrozenBoundaryEdges:
    async def test_a_stop_during_provisional_delivery_leaves_the_frozen_retention_untouched(
        self,
        server: FakeV2TradesServer,
        clock: FakeClock,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
    ) -> None:
        stopping = StoppingCallback()
        poller = await _saturated(server, clock, fake_redis, settings, stopping)
        stopping.poller = poller
        retained_before = await fake_redis.zcard(poller.boundary.identities_key)
        lag_before = poller.status.provider_lag_seconds

        await poller.run_cycle()

        assert stopping.timestamps() == [T0 + 2]
        assert await fake_redis.zcard(poller.boundary.identities_key) == retained_before + 1
        assert poller.status.provider_lag_seconds == lag_before
        assert poller.status.boundary_time == T0 - 1

    async def test_consecutive_unconnected_saturated_pages_are_separate_recorded_gaps(
        self,
        server: FakeV2TradesServer,
        clock: FakeClock,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
        callback: RecordingTradeCallback,
    ) -> None:
        poller = await _saturated(server, clock, fake_redis, settings, callback)
        await poller.run_cycle()
        clock.advance(5)
        for offset in range(6, 10):
            server.publish(trade_row(timestamp=T0 + offset, transaction=100 + offset))
        for transaction in range(110, 128):
            server.publish(trade_row(timestamp=T0 + 10, transaction=transaction))
        await poller.run_cycle()
        clock.advance(600)

        await poller.run_cycle()

        gaps = {(event.from_time, event.reason) for event in poller.status.loss_events}
        assert gaps == {
            (T0 - 1, LossReason.HORIZON_EXPIRED),
            (T0 + 5, LossReason.HORIZON_EXPIRED),
        }

    async def test_an_empty_page_during_a_gap_keeps_possible_data_loss_visible(
        self,
        server: FakeV2TradesServer,
        clock: FakeClock,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
        callback: RecordingTradeCallback,
    ) -> None:
        poller = await _saturated(server, clock, fake_redis, settings, callback)
        await poller.run_cycle()
        for index in range(0, 22):
            server.retract(synthetic_transaction(index))
        clock.advance(5)

        await poller.run_cycle()

        status = poller.status
        assert status.counts["empty_responses"] == 1
        assert status.consecutive_failures == 0
        assert status.state is IngestionState.POSSIBLE_DATA_LOSS

    async def test_an_anchor_without_a_reported_checkpoint_skips_the_boundary_gauge(
        self,
        server: FakeV2TradesServer,
        clock: FakeClock,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
        callback: RecordingTradeCallback,
    ) -> None:
        _seed_history(server, count=2)
        poller = _poller(server, clock, fake_redis, settings, callback)
        poller.boundary = UnreportedCheckpointBoundary(
            fake_redis,
            trades_url=settings.trades_url,
            coverage=settings.trades_coverage.value,
            horizon_seconds=settings.trades_recovery_horizon_seconds,
            clock=clock,
        )
        gauge_before = _metric("polymarket_ingest_boundary_timestamp")

        await poller.run_cycle()

        assert _metric("polymarket_ingest_boundary_timestamp") == gauge_before
        assert poller.state is IngestionState.RUNNING
        assert poller.status.counts[RowDisposition.ANCHOR_HISTORY.value] == 2
