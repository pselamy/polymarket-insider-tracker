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
    @pytest.mark.parametrize(
        ("field", "expected"),
        [
            ("trades", []),
            ("state", IngestionState.RUNNING),
            ("boundary_time", T0 - 1),
            ("origin", BoundaryOrigin.FIRST_START),
            ("anchor_history", 5),
            ("emitted", 0),
            ("states", [IngestionState.STARTING, IngestionState.RUNNING]),
            ("identities", 5),
        ],
    )
    async def test_first_page_anchors_the_boundary_without_emission(
        self,
        field: str,
        expected: object,
        server: FakeV2TradesServer,
        clock: FakeClock,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
        callback: RecordingTradeCallback,
        states: RecordingStateCallback,
    ) -> None:
        # Arrange
        _seed_history(server, count=5)
        poller = _poller(server, clock, fake_redis, settings, callback, states=states)

        # Act
        await poller.run_cycle()
        status = poller.status
        observed = {
            "trades": callback.trades,
            "state": status.state,
            "boundary_time": status.boundary_time,
            "origin": status.boundary_origin,
            "anchor_history": status.counts[RowDisposition.ANCHOR_HISTORY.value],
            "emitted": status.counts[RowDisposition.EMITTED.value],
            "states": states.states,
            "identities": await fake_redis.zcard(poller.boundary.identities_key),
        }

        # Assert
        assert observed[field] == expected

    @pytest.mark.parametrize(
        ("field", "expected"), [("anchor_history", 2), ("padding", 1), ("identities", 2)]
    )
    async def test_first_start_pads_history_beyond_the_horizon(
        self,
        field: str,
        expected: int,
        server: FakeV2TradesServer,
        clock: FakeClock,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
        callback: RecordingTradeCallback,
    ) -> None:
        # Arrange
        server.publish(trade_row(timestamp=T0 - 1, transaction=1))
        server.publish(trade_row(timestamp=T0 - 1 - 600, transaction=2))
        server.publish(trade_row(timestamp=T0 - 1 - 601, transaction=3))
        poller = _poller(server, clock, fake_redis, settings, callback)

        # Act
        await poller.run_cycle()
        observed = {
            "anchor_history": poller.status.counts[RowDisposition.ANCHOR_HISTORY.value],
            "padding": poller.status.counts[RowDisposition.PADDING.value],
            "identities": await fake_redis.zcard(poller.boundary.identities_key),
        }

        # Assert
        assert observed[field] == expected


class TestHealthyCycles:
    @pytest.mark.parametrize(
        ("field", "expected"),
        [
            ("wallets", [synthetic_wallet(1), synthetic_wallet(2)]),
            ("trade_ids", {synthetic_transaction(7)}),
            ("emitted", 2),
            ("duplicate", 2),
        ],
    )
    async def test_exact_repeats_are_suppressed_while_multi_wallet_rows_are_distinct(
        self,
        field: str,
        expected: object,
        server: FakeV2TradesServer,
        anchored: TradePoller,
        callback: RecordingTradeCallback,
    ) -> None:
        # Arrange
        poller = anchored
        taker = trade_row(timestamp=T0 + 1, transaction=7, wallet=1, side="BUY")
        maker = trade_row(timestamp=T0 + 1, transaction=7, wallet=2, side="SELL")
        server.publish(taker)
        server.publish(maker)
        server.publish(dict(taker))

        # Act
        await poller.run_cycle()
        observed = {
            "wallets": sorted(trade.wallet_address for trade in callback.trades),
            "trade_ids": {trade.trade_id for trade in callback.trades},
            "emitted": poller.status.counts[RowDisposition.EMITTED.value],
            "duplicate": poller.status.counts[RowDisposition.DUPLICATE.value],
        }

        # Assert
        assert observed[field] == expected

    @pytest.mark.parametrize(
        "field",
        [
            "timestamps",
            "wallets",
            "second_emitted",
            "second_duplicate",
            "second_boundary",
            "second_origin",
            "third_emitted",
            "third_duplicate",
            "count",
            "window",
        ],
    )
    async def test_new_distinct_observations_are_delivered_oldest_first_exactly_once(
        self,
        field: str,
        server: FakeV2TradesServer,
        clock: FakeClock,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
        callback: RecordingTradeCallback,
    ) -> None:
        # Arrange
        _seed_history(server, count=5)
        poller = _poller(server, clock, fake_redis, settings, callback)
        await poller.run_cycle()
        clock.advance(5)
        server.publish(trade_row(timestamp=T0 + 3, transaction=13, wallet=3))
        server.publish(trade_row(timestamp=T0 + 1, transaction=11, wallet=1))
        server.publish(trade_row(timestamp=T0 + 2, transaction=12, wallet=2))

        # Act
        await poller.run_cycle()
        second = poller.status
        clock.advance(5)
        await poller.run_cycle()
        third = poller.status

        observed = {
            "timestamps": callback.timestamps(),
            "wallets": [trade.wallet_address for trade in callback.trades],
            "second_emitted": second.counts[RowDisposition.EMITTED.value],
            "second_duplicate": second.counts[RowDisposition.DUPLICATE.value],
            "second_boundary": second.boundary_time,
            "second_origin": second.boundary_origin,
            "third_emitted": third.counts[RowDisposition.EMITTED.value],
            "third_duplicate": third.counts[RowDisposition.DUPLICATE.value],
            "count": len(callback.trades),
            "window": dict(poller.boundary.window),
        }
        expected = {
            "timestamps": [T0 + 1, T0 + 2, T0 + 3],
            "wallets": [synthetic_wallet(1), synthetic_wallet(2), synthetic_wallet(3)],
            "second_emitted": 3,
            "second_duplicate": 1,
            "second_boundary": T0 + 3,
            "second_origin": BoundaryOrigin.PROVEN,
            "third_emitted": 3,
            "third_duplicate": 5,
            "count": 3,
            "window": {
                member.decode(): int(score)
                for member, score in await scored_members(
                    fake_redis, poller.boundary.identities_key
                )
            },
        }

        # Assert
        assert observed[field] == expected[field]

    @pytest.mark.parametrize(
        ("field", "expected"),
        [
            ("deferred", 1),
            ("deferred_boundary", T0 + 5),
            ("latest_seen", datetime.fromtimestamp(T0 + 9, tz=UTC)),
            ("last_trade", datetime.fromtimestamp(T0 + 5, tz=UTC)),
            ("timestamps", [T0 + 5, T0 + 9]),
            ("boundary", T0 + 9),
        ],
    )
    async def test_rows_newer_than_the_cutoff_are_deferred_then_reacquired(
        self,
        field: str,
        expected: object,
        server: FakeV2TradesServer,
        clock: FakeClock,
        anchored: TradePoller,
        callback: RecordingTradeCallback,
    ) -> None:
        # Arrange
        poller = anchored
        server.publish(trade_row(timestamp=T0 + 5, transaction=5))
        server.publish(trade_row(timestamp=T0 + 9, transaction=9))

        # Act
        await poller.run_cycle()
        deferred = poller.status
        clock.advance(5)
        await poller.run_cycle()

        observed = {
            "deferred": deferred.counts[RowDisposition.DEFERRED_FUTURE_CYCLE.value],
            "deferred_boundary": deferred.boundary_time,
            "latest_seen": deferred.latest_seen_at,
            "last_trade": deferred.last_trade_at,
            "timestamps": callback.timestamps(),
            "boundary": poller.status.boundary_time,
        }

        # Assert
        assert observed[field] == expected

    @pytest.mark.parametrize(
        ("field", "expected"),
        [
            ("outcomes", [("Yes", 1), ("", 0), ("Yes", 0)]),
            ("counts", {"provided": 5, "repaired": 1, "unknown": 1}),
        ],
    )
    async def test_missing_outcome_is_repaired_from_cached_metadata_or_reported_unknown(
        self,
        field: str,
        expected: object,
        server: FakeV2TradesServer,
        clock: FakeClock,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
        callback: RecordingTradeCallback,
    ) -> None:
        # Arrange
        poller = await _anchored(server, clock, fake_redis, settings, callback, metadata=_yes_no())
        _publish_missing_outcome(server, timestamp=T0 + 1, transaction=1)
        _publish_missing_outcome(server, timestamp=T0 + 2, transaction=2, market="0xunknown")
        server.publish(trade_row(timestamp=T0 + 3, transaction=3))

        # Act
        await poller.run_cycle()
        observed = {
            "outcomes": [(trade.outcome, trade.outcome_index) for trade in callback.trades],
            "counts": poller.status.outcome_counts,
        }

        # Assert
        assert observed[field] == expected

    @pytest.mark.parametrize(
        ("field", "expected"),
        [
            ("trades", 2),
            ("errors", 2),
            ("state", IngestionState.RUNNING),
            ("boundary", T0 + 2),
            ("logged", True),
        ],
    )
    async def test_callback_errors_are_counted_and_do_not_stop_the_cycle(
        self,
        field: str,
        expected: object,
        server: FakeV2TradesServer,
        clock: FakeClock,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        # Arrange
        callback = RecordingTradeCallback(failing=RuntimeError("downstream exploded"))
        poller = await _anchored(server, clock, fake_redis, settings, callback)
        server.publish(trade_row(timestamp=T0 + 1, transaction=1))
        server.publish(trade_row(timestamp=T0 + 2, transaction=2))

        # Act
        with caplog.at_level(logging.ERROR):
            await poller.run_cycle()
        observed = {
            "trades": len(callback.trades),
            "errors": poller.status.counts["callback_errors"],
            "state": poller.status.state,
            "boundary": poller.status.boundary_time,
            "logged": "downstream exploded" in caplog.text,
        }

        # Assert
        assert observed[field] == expected


class TestStatusAndMetrics:
    @pytest.mark.parametrize(
        "field",
        [
            "type",
            "initial_state",
            "initial_boundary",
            "initial_success",
            "initial_lag",
            "state",
            "coverage",
            "boundary",
            "origin",
            "acquisition",
            "success",
            "trade",
            "seen",
            "lag_present",
            "lag_close",
            "processing_lag",
            "failures",
            "error",
            "count_keys",
            "polls",
            "pages",
            "outcomes",
            "rows",
            "span",
            "losses",
            "requests",
        ],
    )
    async def test_status_snapshot_reports_every_documented_field(
        self,
        field: str,
        server: FakeV2TradesServer,
        clock: FakeClock,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
        callback: RecordingTradeCallback,
    ) -> None:
        # Arrange
        _seed_history(server, count=3, newest=T0 - 10)
        poller = _poller(server, clock, fake_redis, settings, callback)
        initial = poller.status
        # Act
        await poller.run_cycle()
        clock.advance(5)
        server.publish(trade_row(timestamp=T0 + 4, transaction=4))
        await poller.run_cycle()

        status = poller.status

        lag = status.provider_lag_seconds
        observed = {
            "type": type(status) is IngestionStatus,
            "initial_state": initial.state,
            "initial_boundary": initial.boundary_time,
            "initial_success": initial.last_success_at,
            "initial_lag": initial.provider_lag_seconds,
            "state": status.state,
            "coverage": status.coverage,
            "boundary": status.boundary_time,
            "origin": status.boundary_origin,
            "acquisition": status.last_acquisition_at,
            "success": status.last_success_at,
            "trade": status.last_trade_at,
            "seen": status.latest_seen_at,
            "lag_present": lag is not None,
            "lag_close": lag is not None and math.isclose(lag, 1.0, rel_tol=1e-6),
            "processing_lag": status.processing_lag_seconds >= 0.0,
            "failures": status.consecutive_failures,
            "error": status.last_error,
            "count_keys": set(status.counts),
            "polls": status.counts["polls"],
            "pages": status.counts["recovery_pages"],
            "outcomes": status.outcome_counts,
            "rows": status.page_rows,
            "span": status.page_span_seconds,
            "losses": status.loss_events,
            "requests": status.requests_last_10s,
        }
        expected = {
            "type": True,
            "initial_state": IngestionState.STOPPED,
            "initial_boundary": None,
            "initial_success": None,
            "initial_lag": None,
            "state": IngestionState.RUNNING,
            "coverage": "all",
            "boundary": T0 + 4,
            "origin": BoundaryOrigin.PROVEN,
            "acquisition": datetime.fromtimestamp(T0 + 5, tz=UTC),
            "success": datetime.fromtimestamp(T0 + 5, tz=UTC),
            "trade": datetime.fromtimestamp(T0 + 4, tz=UTC),
            "seen": datetime.fromtimestamp(T0 + 4, tz=UTC),
            "lag_present": True,
            "lag_close": True,
            "processing_lag": True,
            "failures": 0,
            "error": None,
            "count_keys": {disposition.value for disposition in RowDisposition}
            | {"polls", "recovery_pages", "empty_responses", "retries", "callback_errors"},
            "polls": 2,
            "pages": 0,
            "outcomes": {"provided": 7, "repaired": 0, "unknown": 0},
            "rows": 4,
            "span": 4 + 10 + 120,
            "losses": (),
            "requests": 2,
        }

        # Assert
        assert observed[field] == expected[field]

    @pytest.mark.parametrize(
        ("field", "expected"),
        [
            ("state", 2.0),
            ("emitted", 1),
            ("success", 2),
            ("boundary", float(T0 + 1)),
            ("provider_lag_close", True),
            ("page_span", 62.0),
            ("request_duration_count_sufficient", True),
        ],
    )
    async def test_metrics_mirror_state_rows_boundary_and_requests(
        self,
        field: str,
        expected: object,
        server: FakeV2TradesServer,
        clock: FakeClock,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
        callback: RecordingTradeCallback,
    ) -> None:
        # Arrange
        emitted_before = _metric("polymarket_ingest_rows_total", disposition="emitted")
        success_before = _metric("polymarket_ingest_requests_total", outcome="success")
        poller = await _anchored(server, clock, fake_redis, settings, callback)
        server.publish(trade_row(timestamp=T0 + 1, transaction=1))
        # Act
        await poller.run_cycle()
        observed = {
            "state": _metric("polymarket_ingest_state"),
            "emitted": _metric("polymarket_ingest_rows_total", disposition="emitted")
            - emitted_before,
            "success": _metric("polymarket_ingest_requests_total", outcome="success")
            - success_before,
            "boundary": _metric("polymarket_ingest_boundary_timestamp_seconds"),
            "provider_lag_close": math.isclose(
                _metric("polymarket_ingest_provider_lag_seconds"), 4.0, rel_tol=1e-6
            ),
            "page_span": _metric("polymarket_ingest_page_span_seconds"),
            "request_duration_count_sufficient": (
                _metric("polymarket_ingest_request_duration_seconds_count") >= 2
            ),
        }

        # Assert
        assert observed[field] == expected


class TestLifecycle:
    @pytest.mark.parametrize(
        ("field", "expected"),
        [
            ("requests", [NOW, NOW + 5, NOW + 10]),
            ("initial_states", [IngestionState.STARTING, IngestionState.RUNNING]),
            ("last_state", IngestionState.STOPPED),
            ("state", IngestionState.STOPPED),
        ],
    )
    async def test_start_runs_cycles_on_the_poll_cadence_until_stopped(
        self,
        field: str,
        expected: object,
        server: FakeV2TradesServer,
        clock: FakeClock,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
        callback: RecordingTradeCallback,
        states: RecordingStateCallback,
    ) -> None:
        # Arrange
        _seed_history(server, count=2)
        poller = _poller(server, clock, fake_redis, settings, callback, states=states)

        # Act
        task = asyncio.create_task(poller.start())
        await _run_until(lambda: len(server.requests) >= 3)
        await poller.stop()
        await asyncio.wait_for(task, timeout=1.0)

        observed = {
            "requests": [request.at for request in server.requests][:3],
            "initial_states": states.states[:2],
            "last_state": states.states[-1],
            "state": poller.state,
        }

        # Assert
        assert observed[field] == expected

    @pytest.mark.parametrize(
        ("field", "expected"), [("state", IngestionState.STOPPED), ("requests", [])]
    )
    async def test_stop_before_start_is_a_no_op(
        self,
        field: str,
        expected: object,
        server: FakeV2TradesServer,
        clock: FakeClock,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
        callback: RecordingTradeCallback,
    ) -> None:
        # Arrange
        poller = _poller(server, clock, fake_redis, settings, callback)

        # Act
        await poller.stop()
        observed = {"state": poller.state, "requests": server.requests}

        # Assert
        assert observed[field] == expected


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
    """A consumer whose process is cancelled during the first delivery."""

    async def __call__(self, trade: TradeEvent) -> None:
        await super().__call__(trade)
        if len(self.trades) == 1:
            raise asyncio.CancelledError


class InterruptedBeforeWorkCallback(RecordingTradeCallback):
    """A consumer cancelled after the identity write, before recording any work."""

    async def __call__(self, trade: TradeEvent) -> None:
        del trade
        raise asyncio.CancelledError


def _fail_nth_zadd(
    fake_redis: FakeAsyncRedis, monkeypatch: pytest.MonkeyPatch, target: int
) -> None:
    """Fail the ``target``-th Redis ``zadd`` call once, then delegate normally."""
    original = fake_redis.zadd
    calls = 0

    async def guarded_zadd(name: str, mapping: dict[str, float]) -> object:
        nonlocal calls
        calls += 1
        if calls == target:
            raise ConnectionError("redis identity write failed")
        return await original(name, mapping)

    monkeypatch.setattr(fake_redis, "zadd", guarded_zadd)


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
    @pytest.mark.parametrize(
        "field",
        [
            "state",
            "failures",
            "error_present",
            "fragment",
            "redacted",
            "retries",
            "boundary",
            "recovered_state",
            "recovered_failures",
            "recovered_error",
            "timestamps",
            "states",
        ],
    )
    async def test_exhausted_retries_degrade_and_the_next_success_recovers(
        self,
        field: str,
        server: FakeV2TradesServer,
        clock: FakeClock,
        anchored: TradePoller,
        callback: RecordingTradeCallback,
        states: RecordingStateCallback,
        fault: Fault,
        fragment: str,
    ) -> None:
        # Arrange
        poller = anchored
        server.fail_next(fault, times=5)

        # Act
        await poller.run_cycle()
        degraded = poller.status
        clock.advance(5)
        server.publish(trade_row(timestamp=T0 + 6, transaction=6))
        await poller.run_cycle()

        error = degraded.last_error
        observed = {
            "state": degraded.state,
            "failures": degraded.consecutive_failures,
            "error_present": error is not None,
            "fragment": fragment in (error or ""),
            "redacted": "?" not in (error or ""),
            "retries": degraded.counts["retries"],
            "boundary": degraded.boundary_time,
            "recovered_state": poller.status.state,
            "recovered_failures": poller.status.consecutive_failures,
            "recovered_error": poller.status.last_error,
            "timestamps": callback.timestamps(),
            "states": states.states[-2:],
        }
        expected = {
            "state": IngestionState.DEGRADED,
            "failures": 1,
            "error_present": True,
            "fragment": True,
            "redacted": True,
            "retries": 4,
            "boundary": T0 - 1,
            "recovered_state": IngestionState.RUNNING,
            "recovered_failures": 0,
            "recovered_error": None,
            "timestamps": [T0 + 6],
            "states": [IngestionState.DEGRADED, IngestionState.RUNNING],
        }

        # Assert
        assert observed[field] == expected[field]

    @pytest.mark.parametrize(
        ("field", "expected"),
        [
            ("state", IngestionState.RUNNING),
            ("retries", 2),
            ("timestamps", [T0 + 1]),
            ("sleeps", [2.0, 2.0]),
        ],
    )
    async def test_a_recovered_retry_within_the_budget_never_degrades(
        self,
        field: str,
        expected: object,
        server: FakeV2TradesServer,
        clock: FakeClock,
        anchored: TradePoller,
        callback: RecordingTradeCallback,
    ) -> None:
        # Arrange
        poller = anchored
        server.fail_next(throttled("2"), times=2)
        server.publish(trade_row(timestamp=T0 + 1, transaction=1))

        # Act
        await poller.run_cycle()
        observed = {
            "state": poller.status.state,
            "retries": poller.status.counts["retries"],
            "timestamps": callback.timestamps(),
            "sleeps": clock.sleeps[-2:],
        }

        # Assert
        assert observed[field] == expected


class TestTerminalFailures:
    @pytest.mark.parametrize(
        ("fault", "fragment"),
        [
            (terminal(401), "HTTP 401"),
            (terminal(404), "HTTP 404"),
            (non_list_body(), "incompatible-schema"),
        ],
    )
    @pytest.mark.parametrize(
        "field",
        [
            "state",
            "error_present",
            "fragment",
            "host",
            "path",
            "redacted",
            "requests",
            "state_callback",
            "trades",
        ],
    )
    async def test_terminal_responses_fail_the_poller_with_a_redacted_error(
        self,
        field: str,
        server: FakeV2TradesServer,
        clock: FakeClock,
        anchored: TradePoller,
        callback: RecordingTradeCallback,
        states: RecordingStateCallback,
        fault: Fault,
        fragment: str,
    ) -> None:
        # Arrange
        poller = anchored
        server.fail_next(fault)
        requests_before = len(server.requests)

        # Act
        await poller.run_cycle()
        clock.advance(5)
        await poller.run_cycle()

        status = poller.status
        error = status.last_error
        observed = {
            "state": status.state,
            "error_present": error is not None,
            "fragment": fragment in (error or ""),
            "host": "trades.invalid" in (error or ""),
            "path": "***path***" in (error or ""),
            "redacted": "?" not in (error or ""),
            "requests": len(server.requests),
            "state_callback": states.states[-1],
            "trades": callback.trades,
        }
        expected = {
            "state": IngestionState.FAILED,
            "error_present": True,
            "fragment": True,
            "host": True,
            "path": True,
            "redacted": True,
            "requests": requests_before + 1,
            "state_callback": IngestionState.FAILED,
            "trades": list[TradeEvent](),
        }

        # Assert
        assert observed[field] == expected[field]

    @pytest.mark.parametrize("field", ["state", "error_present", "error_text", "requests"])
    async def test_start_returns_once_the_poller_has_failed(
        self,
        field: str,
        server: FakeV2TradesServer,
        clock: FakeClock,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
        callback: RecordingTradeCallback,
    ) -> None:
        # Arrange
        _seed_history(server, count=2)
        server.fail_next(terminal(403))
        poller = _poller(server, clock, fake_redis, settings, callback)

        # Act
        await asyncio.wait_for(poller.start(), timeout=1.0)
        error = poller.status.last_error
        observed = {
            "state": poller.state,
            "error_present": error is not None,
            "error_text": "HTTP 403" in (error or ""),
            "requests": len(server.requests),
        }
        expected = {
            "state": IngestionState.FAILED,
            "error_present": True,
            "error_text": True,
            "requests": 1,
        }

        # Assert
        assert observed[field] == expected[field]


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
    @pytest.mark.parametrize(
        ("field", "expected"),
        [("pages", 0), ("outcomes", [("No", 1)]), ("unknown", 1)],
    )
    async def test_recovery_placeholder_cannot_replace_a_complete_primary_outcome(
        self,
        field: str,
        expected: object,
        server: FakeV2TradesServer,
        clock: FakeClock,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
        callback: RecordingTradeCallback,
    ) -> None:
        # Arrange
        poller, unknown_before, _ = await _setup_recovery_placeholder_walk(
            server, clock, fake_redis, settings, callback
        )

        # Act
        await poller.run_cycle()

        recovered = [t for t in callback.trades if t.trade_id == synthetic_transaction(1)]
        observed = {
            "pages": poller.status.counts["recovery_pages"],
            "outcomes": [(t.outcome, t.outcome_index) for t in recovered],
            "unknown": poller.status.outcome_counts["unknown"] - unknown_before,
        }

        # Assert
        assert observed[field] == expected

    async def test_recovery_placeholder_walk_fetches_three_cursor_pages(
        self,
        server: FakeV2TradesServer,
        clock: FakeClock,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
        callback: RecordingTradeCallback,
    ) -> None:
        # Arrange
        poller, _, requests_before = await _setup_recovery_placeholder_walk(
            server, clock, fake_redis, settings, callback
        )

        # Act
        await poller.run_cycle()

        # Assert
        assert len(server.requests) == requests_before + 3

    async def test_recovery_placeholder_walk_issues_exact_final_cursor(
        self,
        server: FakeV2TradesServer,
        clock: FakeClock,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
        callback: RecordingTradeCallback,
    ) -> None:
        # Arrange
        poller, _, _ = await _setup_recovery_placeholder_walk(
            server, clock, fake_redis, settings, callback
        )

        # Act
        await poller.run_cycle()

        # Assert
        assert server.requests[-1].params["cursor"] == "cursor-4"

    @pytest.mark.parametrize(
        "field",
        [
            "wallet",
            "side",
            "schema",
            "emitted",
            "timestamps",
            "rows",
            "state",
            "logged",
            "wallet7_hidden",
            "wallet8_hidden",
        ],
    )
    async def test_invalid_rows_are_counted_per_field_while_valid_rows_flow(
        self,
        field: str,
        server: FakeV2TradesServer,
        clock: FakeClock,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
        callback: RecordingTradeCallback,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        # Arrange
        poller = await _anchored(server, clock, fake_redis, settings, callback)
        missing_wallet = trade_row(timestamp=T0 + 1, transaction=1, wallet=7)
        del missing_wallet["proxy_wallet"]
        bad_side = trade_row(timestamp=T0 + 2, transaction=2, wallet=8, side="HOLD")
        server.publish(missing_wallet)
        server.publish(bad_side)
        server.publish("not an object")
        server.publish(trade_row(timestamp=T0 + 3, transaction=3))
        server.publish(trade_row(timestamp=T0 + 4, transaction=4))

        # Act
        with caplog.at_level(logging.WARNING):
            await poller.run_cycle()
        counts = poller.status.counts
        observed = {
            "wallet": counts[RowDisposition.INVALID_PROXY_WALLET.value],
            "side": counts[RowDisposition.INVALID_SIDE.value],
            "schema": counts[RowDisposition.INVALID_SCHEMA.value],
            "emitted": counts[RowDisposition.EMITTED.value],
            "timestamps": callback.timestamps(),
            "rows": poller.status.page_rows,
            "state": poller.status.state,
            "logged": "invalid trade row" in caplog.text,
            "wallet7_hidden": synthetic_wallet(7) not in caplog.text,
            "wallet8_hidden": synthetic_wallet(8) not in caplog.text,
        }
        expected = {
            "wallet": 1,
            "side": 1,
            "schema": 1,
            "emitted": 2,
            "timestamps": [T0 + 3, T0 + 4],
            "rows": 7,
            "state": IngestionState.RUNNING,
            "logged": True,
            "wallet7_hidden": True,
            "wallet8_hidden": True,
        }

        # Assert
        assert observed[field] == expected[field]

    @pytest.mark.parametrize(
        ("field", "expected"),
        [
            ("timestamps", [T0 + 1, T0 + 1, T0 + 2, T0 + 2]),
            ("distinct", 4),
            ("emitted", 4),
            ("boundary", T0 + 2),
        ],
    )
    async def test_out_of_order_and_equal_second_rows_are_delivered_once_in_order(
        self,
        field: str,
        expected: object,
        server: FakeV2TradesServer,
        clock: FakeClock,
        anchored: TradePoller,
        callback: RecordingTradeCallback,
    ) -> None:
        # Arrange
        poller = anchored
        server.publish(trade_row(timestamp=T0 + 2, transaction=22, wallet=2))
        server.publish(trade_row(timestamp=T0 + 1, transaction=11, wallet=1))
        server.publish(trade_row(timestamp=T0 + 2, transaction=21, wallet=3))
        server.publish(trade_row(timestamp=T0 + 1, transaction=12, wallet=4))

        # Act
        await poller.run_cycle()
        clock.advance(5)
        await poller.run_cycle()
        observed = {
            "timestamps": callback.timestamps(),
            "distinct": len({trade.trade_id for trade in callback.trades}),
            "emitted": poller.status.counts[RowDisposition.EMITTED.value],
            "boundary": poller.status.boundary_time,
        }

        # Assert
        assert observed[field] == expected

    @pytest.mark.parametrize(
        ("field", "expected"),
        [
            ("state", IngestionState.RUNNING),
            ("empty", 1),
            ("success", datetime.fromtimestamp(T0, tz=UTC)),
            ("trade", None),
            ("boundary", None),
            ("rows", 0),
            ("trades", []),
        ],
    )
    async def test_empty_response_updates_reachability_without_emission(
        self,
        field: str,
        expected: object,
        server: FakeV2TradesServer,
        clock: FakeClock,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
        callback: RecordingTradeCallback,
    ) -> None:
        # Arrange
        poller = _poller(server, clock, fake_redis, settings, callback)

        # Act
        await poller.run_cycle()
        status = poller.status
        observed = {
            "state": status.state,
            "empty": status.counts["empty_responses"],
            "success": status.last_success_at,
            "trade": status.last_trade_at,
            "boundary": status.boundary_time,
            "rows": status.page_rows,
            "trades": callback.trades,
        }

        # Assert
        assert observed[field] == expected


class TestRestart:
    @pytest.mark.parametrize(
        "field",
        [
            "connected",
            "degraded",
            "initial_loss",
            "initial_trades",
            "recovered",
            "origin",
            "loss_count",
            "final_trades",
        ],
    )
    async def test_failed_reanchor_is_retried_without_replaying_history(
        self,
        field: str,
        server: FakeV2TradesServer,
        clock: FakeClock,
        settings: PolymarketSettings,
    ) -> None:
        # Arrange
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

        # Act
        await restarted.run_cycle()

        initial = {
            "connected": redis_server.connected,
            "degraded": restarted.status.state,
            "initial_loss": restarted.status.loss_events,
            "initial_trades": list(callback.trades),
        }
        redis_server.connected = True
        await restarted.run_cycle()
        observed = {
            **initial,
            "recovered": IngestionState(restarted.status.state),
            "origin": restarted.status.boundary_origin,
            "loss_count": len(restarted.status.loss_events),
            "final_trades": callback.trades,
        }
        expected = {
            "connected": False,
            "degraded": IngestionState.DEGRADED,
            "initial_loss": (),
            "initial_trades": list[TradeEvent](),
            "recovered": IngestionState.RUNNING,
            "origin": BoundaryOrigin.RE_ANCHORED,
            "loss_count": 1,
            "final_trades": list[TradeEvent](),
        }
        await fake_redis.aclose()

        # Assert
        assert observed[field] == expected[field]

    @pytest.mark.parametrize(
        ("field", "expected"),
        [
            ("first", [T0 + 1, T0 + 2]),
            ("second", [T0 + 100, T0 + 101]),
            ("duplicates", 3),
            ("boundary", T0 + 101),
            ("origin", BoundaryOrigin.PROVEN),
            ("losses", ()),
        ],
    )
    async def test_restart_inside_the_horizon_delivers_only_missed_observations(
        self,
        field: str,
        expected: object,
        server: FakeV2TradesServer,
        clock: FakeClock,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
    ) -> None:
        # Arrange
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

        # Act
        await restarted.run_cycle()
        observed = {
            "first": first_run.timestamps(),
            "second": second_run.timestamps(),
            "duplicates": restarted.status.counts[RowDisposition.DUPLICATE.value],
            "boundary": restarted.status.boundary_time,
            "origin": restarted.status.boundary_origin,
            "losses": restarted.status.loss_events,
        }

        # Assert
        assert observed[field] == expected

    @pytest.mark.parametrize(
        "field",
        ["trades", "state", "boundary", "origin", "anchor", "padding", "losses", "saved", "metric"],
    )
    async def test_restart_beyond_the_horizon_records_loss_and_re_anchors_silently(
        self,
        field: str,
        server: FakeV2TradesServer,
        clock: FakeClock,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
    ) -> None:
        # Arrange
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

        # Act
        await restarted.run_cycle()

        status = restarted.status
        observed = {
            "trades": callback.trades,
            "state": status.state,
            "boundary": status.boundary_time,
            "origin": status.boundary_origin,
            "anchor": status.counts[RowDisposition.ANCHOR_HISTORY.value],
            "padding": status.counts[RowDisposition.PADDING.value],
            "losses": status.loss_events,
            "saved": await settled(fake_redis.llen(restarted.boundary.loss_events_key)),
            "metric": _metric(
                "polymarket_ingest_loss_events_total", reason="restart-beyond-horizon"
            )
            - loss_before,
        }
        expected = {
            "trades": list[TradeEvent](),
            "state": IngestionState.RUNNING,
            "boundary": T0 + 654,
            "origin": BoundaryOrigin.RE_ANCHORED,
            "anchor": 5,
            "padding": 2,
            "losses": (
                LossEvent(
                    from_time=T0 - 1,
                    to_time=T0 + 654,
                    reason=LossReason.RESTART_BEYOND_HORIZON,
                    detected_at=T0 + 705,
                    recorded_at=T0 + 705,
                    pages_examined=1,
                ),
            ),
            "saved": 1,
            "metric": 1,
        }

        # Assert
        assert observed[field] == expected[field]


class TestSaturation:
    @pytest.mark.parametrize(("field", "expected"), [("outcome", ("Yes", 1)), ("repaired", 1)])
    async def test_recovery_rows_are_repaired_and_counted(
        self,
        field: str,
        expected: object,
        server: FakeV2TradesServer,
        clock: FakeClock,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
        callback: RecordingTradeCallback,
    ) -> None:
        # Arrange
        server.page_size = 2
        poller = await _anchored(server, clock, fake_redis, settings, callback, metadata=_yes_no())
        _publish_missing_outcome(server, timestamp=T0 + 1, transaction=1)
        server.publish(trade_row(timestamp=T0 + 2, transaction=2))
        server.publish(trade_row(timestamp=T0 + 3, transaction=3))

        # Act
        await poller.run_cycle()

        repaired = next(
            trade for trade in callback.trades if int(trade.timestamp.timestamp()) == T0 + 1
        )
        observed = {
            "outcome": (repaired.outcome, repaired.outcome_index),
            "repaired": poller.status.outcome_counts["repaired"],
        }

        # Assert
        assert observed[field] == expected

    @pytest.mark.parametrize(
        "field", ["timestamps", "state", "boundary", "pages", "requests", "cursor", "losses"]
    )
    async def test_recovery_page_proves_a_saturated_primary_page(
        self,
        field: str,
        server: FakeV2TradesServer,
        clock: FakeClock,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
        callback: RecordingTradeCallback,
    ) -> None:
        # Arrange
        server.page_size = 2
        poller = await _anchored(server, clock, fake_redis, settings, callback)
        server.publish(trade_row(timestamp=T0 + 1, transaction=1))
        server.publish(trade_row(timestamp=T0 + 2, transaction=2))
        requests_before = len(server.requests)

        # Act
        await poller.run_cycle()
        status = poller.status
        observed = {
            "timestamps": callback.timestamps(),
            "state": status.state,
            "boundary": status.boundary_time,
            "pages": status.counts["recovery_pages"],
            "requests": len(server.requests),
            "cursor": server.requests[-1].params["cursor"],
            "losses": status.loss_events,
        }
        expected = {
            "timestamps": [T0 + 1, T0 + 2],
            "state": IngestionState.RUNNING,
            "boundary": T0 + 2,
            "pages": 0,
            "requests": requests_before + 2,
            "cursor": "cursor-2",
            "losses": (),
        }

        # Assert
        assert observed[field] == expected[field]

    @pytest.mark.parametrize(
        "field",
        [
            "frozen_state",
            "frozen_boundary",
            "frozen_origin",
            "frozen_pages",
            "frozen_losses",
            "first_timestamps",
            "saved",
            "state",
            "boundary",
            "pages",
            "timestamps",
            "last_trade",
            "states",
        ],
    )
    async def test_unproven_pages_freeze_the_boundary_and_keep_flowing_provisionally(
        self,
        field: str,
        server: FakeV2TradesServer,
        clock: FakeClock,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
        callback: RecordingTradeCallback,
        states: RecordingStateCallback,
    ) -> None:
        # Arrange
        poller = await _saturated(server, clock, fake_redis, settings, callback, states=states)

        # Act
        await poller.run_cycle()
        frozen = poller.status
        clock.advance(5)
        server.publish(trade_row(timestamp=T0 + 6, transaction=22))
        await poller.run_cycle()
        continued = poller.status

        expected_first = [T0 + 2, T0 + 3, T0 + 4, *([T0 + 5] * 17)]
        observed = {
            "frozen_state": frozen.state,
            "frozen_boundary": frozen.boundary_time,
            "frozen_origin": frozen.boundary_origin,
            "frozen_pages": frozen.counts["recovery_pages"],
            "frozen_losses": frozen.loss_events,
            "first_timestamps": callback.timestamps()[:20],
            "saved": await as_bytes(
                fake_redis.hget(poller.boundary.checkpoint_key, "boundary_time")
            ),
            "state": continued.state,
            "boundary": continued.boundary_time,
            "pages": continued.counts["recovery_pages"],
            "timestamps": callback.timestamps(),
            "last_trade": continued.last_trade_at,
            "states": states.states[-1],
        }
        expected = {
            "frozen_state": IngestionState.POSSIBLE_DATA_LOSS,
            "frozen_boundary": T0 - 1,
            "frozen_origin": BoundaryOrigin.FIRST_START,
            "frozen_pages": 1,
            "frozen_losses": (),
            "first_timestamps": expected_first,
            "saved": str(T0 - 1).encode(),
            "state": IngestionState.POSSIBLE_DATA_LOSS,
            "boundary": T0 - 1,
            "pages": 2,
            "timestamps": [*expected_first, T0 + 6],
            "last_trade": datetime.fromtimestamp(T0 + 6, tz=UTC),
            "states": IngestionState.POSSIBLE_DATA_LOSS,
        }

        # Assert
        assert observed[field] == expected[field]

    @pytest.mark.parametrize(
        "field", ["initial_state", "state", "boundary", "origin", "losses", "timestamps"]
    )
    async def test_a_later_page_proving_the_frozen_boundary_closes_the_gap_without_loss(
        self,
        field: str,
        server: FakeV2TradesServer,
        clock: FakeClock,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
        callback: RecordingTradeCallback,
    ) -> None:
        # Arrange
        poller = await _saturated(server, clock, fake_redis, settings, callback)
        await poller.run_cycle()
        initial_state = poller.state
        clock.advance(5)
        server.page_size = 100

        # Act
        await poller.run_cycle()
        status = poller.status
        observed = {
            "initial_state": initial_state,
            "state": status.state,
            "boundary": status.boundary_time,
            "origin": status.boundary_origin,
            "losses": status.loss_events,
            "timestamps": callback.timestamps(),
        }
        expected = {
            "initial_state": IngestionState.POSSIBLE_DATA_LOSS,
            "state": IngestionState.RUNNING,
            "boundary": T0 + 5,
            "origin": BoundaryOrigin.PROVEN,
            "losses": (),
            "timestamps": [T0 + 2, T0 + 3, T0 + 4, *([T0 + 5] * 17), T0 + 1],
        }

        # Assert
        assert observed[field] == expected[field]

    @pytest.mark.parametrize(
        "field", ["state", "boundary", "origin", "losses", "saved", "metric", "states"]
    )
    async def test_horizon_expiry_records_the_gap_and_re_anchors(
        self,
        field: str,
        server: FakeV2TradesServer,
        clock: FakeClock,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
        callback: RecordingTradeCallback,
        states: RecordingStateCallback,
    ) -> None:
        # Arrange
        loss_before = _metric("polymarket_ingest_loss_events_total", reason="horizon-expired")
        poller = await _saturated(server, clock, fake_redis, settings, callback, states=states)
        await poller.run_cycle()
        clock.advance(5)
        server.publish(trade_row(timestamp=T0 + 6, transaction=22))
        await poller.run_cycle()
        clock.advance(600)

        # Act
        await poller.run_cycle()

        status = poller.status
        observed = {
            "state": status.state,
            "boundary": status.boundary_time,
            "origin": status.boundary_origin,
            "losses": status.loss_events,
            "saved": await as_bytes(
                fake_redis.hget(poller.boundary.checkpoint_key, "boundary_time")
            ),
            "metric": _metric("polymarket_ingest_loss_events_total", reason="horizon-expired")
            - loss_before,
            "states": states.states[-2:],
        }
        expected = {
            "state": IngestionState.RUNNING,
            "boundary": T0 + 6,
            "origin": BoundaryOrigin.RE_ANCHORED,
            "losses": (
                LossEvent(
                    from_time=T0 - 1,
                    to_time=T0 + 2,
                    reason=LossReason.HORIZON_EXPIRED,
                    detected_at=T0 + 5,
                    recorded_at=T0 + 615,
                    pages_examined=6,
                ),
            ),
            "saved": str(T0 + 6).encode(),
            "metric": 1,
            "states": [IngestionState.POSSIBLE_DATA_LOSS, IngestionState.RUNNING],
        }

        # Assert
        assert observed[field] == expected[field]

    @pytest.mark.parametrize(
        "field",
        [
            "retracted",
            "mismatch_state",
            "mismatch_boundary",
            "timestamps",
            "state",
            "reason",
            "from",
            "to",
        ],
    )
    async def test_missing_retained_identity_is_a_continuity_mismatch(
        self,
        field: str,
        server: FakeV2TradesServer,
        clock: FakeClock,
        anchored: TradePoller,
        callback: RecordingTradeCallback,
    ) -> None:
        # Arrange
        poller = anchored
        retained = trade_row(timestamp=T0 + 1, transaction=31)
        server.publish(retained)
        server.publish(trade_row(timestamp=T0 + 2, transaction=32))
        await poller.run_cycle()
        clock.advance(5)
        retracted = server.retract(str(retained["transaction_hash"]))
        server.publish(trade_row(timestamp=T0 + 7, transaction=7))

        # Act
        await poller.run_cycle()
        mismatch = poller.status
        clock.advance(600)
        await poller.run_cycle()

        event = poller.status.loss_events[0]
        observed = {
            "retracted": retracted,
            "mismatch_state": mismatch.state,
            "mismatch_boundary": mismatch.boundary_time,
            "timestamps": callback.timestamps(),
            "state": poller.status.state,
            "reason": event.reason,
            "from": event.from_time,
            "to": event.to_time,
        }
        expected = {
            "retracted": 1,
            "mismatch_state": IngestionState.POSSIBLE_DATA_LOSS,
            "mismatch_boundary": T0 + 2,
            "timestamps": [T0 + 1, T0 + 2, T0 + 7],
            "state": IngestionState.RUNNING,
            "reason": LossReason.CONTINUITY_MISMATCH,
            "from": T0 + 2,
            "to": T0 - 61,
        }

        # Assert
        assert observed[field] == expected[field]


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
        # Arrange
        server.publish(trade_row(timestamp=T0 - 2, transaction=0))
        server.publish(trade_row(timestamp=T0 - 1, transaction=1))
        poller = _poller(server, clock, fake_redis, settings, callback)
        await poller.run_cycle()
        clock.advance(655)
        server.publish(trade_row(timestamp=T0 + 650, transaction=650))
        await poller.run_cycle()
        server.publish(trade_row(timestamp=T0 + 620, transaction=620))

        # Act
        await poller.run_cycle()

        # Assert
        assert callback.timestamps() == [T0 + 650, T0 + 620]

    @pytest.mark.parametrize(
        "field", ["anchor", "timestamps", "state", "boundary", "pages", "padding", "emitted"]
    )
    async def test_recovery_page_never_replays_history_older_than_the_anchor(
        self,
        field: str,
        server: FakeV2TradesServer,
        clock: FakeClock,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
        callback: RecordingTradeCallback,
    ) -> None:
        """Rows inside the horizon but deeper than the first page are pre-start history."""
        # Arrange
        server.page_size = 2
        server.publish(trade_row(timestamp=T0 - 121, transaction=121))
        server.publish(trade_row(timestamp=T0 - 61, transaction=61))
        server.publish(trade_row(timestamp=T0 - 1, transaction=1))
        poller = _poller(server, clock, fake_redis, settings, callback)
        await poller.run_cycle()
        anchor_count = poller.status.counts[RowDisposition.ANCHOR_HISTORY.value]
        clock.advance(5)
        server.publish(trade_row(timestamp=T0 + 1, transaction=2))

        # Act
        await poller.run_cycle()
        status = poller.status
        observed = {
            "anchor": anchor_count,
            "timestamps": callback.timestamps(),
            "state": status.state,
            "boundary": status.boundary_time,
            "pages": status.counts["recovery_pages"],
            "padding": status.counts[RowDisposition.PADDING.value],
            "emitted": status.counts[RowDisposition.EMITTED.value],
        }
        expected = {
            "anchor": 2,
            "timestamps": [T0 + 1],
            "state": IngestionState.RUNNING,
            "boundary": T0 + 1,
            "pages": 0,
            "padding": 2,
            "emitted": 1,
        }

        # Assert
        assert observed[field] == expected[field]

    async def test_pre_start_history_walk_fetches_two_pages_after_anchor(
        self,
        server: FakeV2TradesServer,
        clock: FakeClock,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
        callback: RecordingTradeCallback,
    ) -> None:
        # Arrange
        poller = await _setup_pre_start_history_walk(server, clock, fake_redis, settings, callback)

        # Act
        await poller.run_cycle()

        # Assert
        assert len(server.requests) == 3

    async def test_pre_start_history_walk_issues_exact_second_page_cursor(
        self,
        server: FakeV2TradesServer,
        clock: FakeClock,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
        callback: RecordingTradeCallback,
    ) -> None:
        # Arrange
        poller = await _setup_pre_start_history_walk(server, clock, fake_redis, settings, callback)

        # Act
        await poller.run_cycle()

        # Assert
        assert server.requests[-1].params["cursor"] == "cursor-2"


class TestStopAndCrash:
    @pytest.mark.parametrize(
        "field",
        ["timestamps", "emitted", "boundary", "saved", "state", "resumed", "resumed_boundary"],
    )
    async def test_graceful_stop_mid_page_leaves_no_partial_checkpoint(
        self,
        field: str,
        server: FakeV2TradesServer,
        clock: FakeClock,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
    ) -> None:
        # Arrange
        stopping = StoppingCallback()
        poller = await _anchored(server, clock, fake_redis, settings, stopping)
        stopping.poller = poller
        for offset in range(1, 4):
            server.publish(trade_row(timestamp=T0 + offset, transaction=offset))

        # Act
        await poller.run_cycle()

        first = {
            "timestamps": stopping.timestamps(),
            "emitted": poller.status.counts[RowDisposition.EMITTED.value],
            "boundary": poller.status.boundary_time,
            "saved": await as_bytes(
                fake_redis.hget(poller.boundary.checkpoint_key, "boundary_time")
            ),
            "state": poller.state,
        }
        resumed = RecordingTradeCallback()
        restarted = _poller(server, clock, fake_redis, settings, resumed)
        await restarted.run_cycle()
        observed = {
            **first,
            "resumed": resumed.timestamps(),
            "resumed_boundary": restarted.status.boundary_time,
        }
        expected = {
            "timestamps": [T0 + 1],
            "emitted": 1,
            "boundary": T0 - 1,
            "saved": str(T0 - 1).encode(),
            "state": IngestionState.STOPPED,
            "resumed": [T0 + 2, T0 + 3],
            "resumed_boundary": T0 + 3,
        }

        # Assert
        assert observed[field] == expected[field]

    @pytest.mark.parametrize(
        ("fail_on_write", "during_timestamps"),
        [(1, []), (2, [T0 + 1])],
    )
    async def test_failing_identity_write_never_delivers_a_trade_twice(
        self,
        fail_on_write: int,
        during_timestamps: list[int],
        server: FakeV2TradesServer,
        clock: FakeClock,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        # Arrange
        callback = RecordingTradeCallback()
        poller = await _anchored(server, clock, fake_redis, settings, callback)
        for offset in range(1, 4):
            server.publish(trade_row(timestamp=T0 + offset, transaction=offset))
        _fail_nth_zadd(fake_redis, monkeypatch, fail_on_write)

        # Act
        await poller.run_cycle()
        during = (callback.timestamps(), poller.state, poller.status.boundary_time)
        clock.advance(5)
        await poller.run_cycle()
        after = (callback.timestamps(), poller.state, poller.status.boundary_time)

        # Assert
        assert (during, after) == (
            (during_timestamps, IngestionState.DEGRADED, T0 - 1),
            ([T0 + 1, T0 + 2, T0 + 3], IngestionState.RUNNING, T0 + 3),
        )

    @pytest.mark.parametrize("field", ["interrupted", "identities", "resumed", "boundary"])
    async def test_a_crash_after_identity_write_loses_at_most_that_observation(
        self,
        field: str,
        server: FakeV2TradesServer,
        clock: FakeClock,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
    ) -> None:
        # Arrange
        interrupted = InterruptedCallback()
        poller = await _anchored(server, clock, fake_redis, settings, interrupted)
        for offset in range(1, 4):
            server.publish(trade_row(timestamp=T0 + offset, transaction=offset))

        # Act
        with pytest.raises(asyncio.CancelledError):
            await poller.run_cycle()

        interrupted_timestamps = interrupted.timestamps()
        identities = await fake_redis.zcard(poller.boundary.identities_key)

        resumed = RecordingTradeCallback()
        restarted = _poller(server, clock, fake_redis, settings, resumed)
        await restarted.run_cycle()

        observed = {
            "interrupted": interrupted_timestamps,
            "identities": identities,
            "resumed": resumed.timestamps(),
            "boundary": restarted.status.boundary_time,
        }
        expected = {
            "interrupted": [T0 + 1],
            "identities": 3,
            "resumed": [T0 + 2, T0 + 3],
            "boundary": T0 + 3,
        }

        # Assert
        assert observed[field] == expected[field]

    async def test_a_stop_between_identity_write_and_callback_loses_only_that_observation(
        self,
        server: FakeV2TradesServer,
        clock: FakeClock,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
    ) -> None:
        # Arrange
        interrupted = InterruptedBeforeWorkCallback()
        poller = await _anchored(server, clock, fake_redis, settings, interrupted)
        for offset in range(1, 4):
            server.publish(trade_row(timestamp=T0 + offset, transaction=offset))

        # Act
        with pytest.raises(asyncio.CancelledError):
            await poller.run_cycle()
        identities = await fake_redis.zcard(poller.boundary.identities_key)
        resumed = RecordingTradeCallback()
        restarted = _poller(server, clock, fake_redis, settings, resumed)
        await restarted.run_cycle()

        # Assert
        assert (
            interrupted.timestamps(),
            identities,
            resumed.timestamps(),
            restarted.status.boundary_time,
        ) == ([], 3, [T0 + 2, T0 + 3], T0 + 3)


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
    @pytest.mark.parametrize("field", ["warning", "running", "task_done", "state"])
    async def test_a_second_start_while_running_warns_and_leaves_the_loop_alone(
        self,
        field: str,
        server: FakeV2TradesServer,
        clock: FakeClock,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
        callback: RecordingTradeCallback,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        # Arrange
        _seed_history(server, count=2)
        poller = _poller(server, clock, fake_redis, settings, callback)
        task = asyncio.create_task(poller.start())
        await _run_until(lambda: len(server.requests) >= 1)

        # Act
        with caplog.at_level(logging.WARNING):
            await asyncio.wait_for(poller.start(), timeout=1.0)

        warning = "Trade poller already running" in caplog.text
        running = poller.is_running
        task_done = task.done()
        await poller.stop()
        await asyncio.wait_for(task, timeout=1.0)
        observed = {
            "warning": warning,
            "running": running,
            "task_done": task_done,
            "state": poller.state,
        }
        expected = {
            "warning": True,
            "running": True,
            "task_done": False,
            "state": IngestionState.STOPPED,
        }

        # Assert
        assert observed[field] == expected[field]

    @pytest.mark.parametrize(
        ("field", "expected"), [("running", False), ("state", IngestionState.STOPPED)]
    )
    async def test_an_external_cancellation_propagates_and_still_stops_the_poller(
        self,
        field: str,
        expected: object,
        server: FakeV2TradesServer,
        clock: FakeClock,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
        callback: RecordingTradeCallback,
    ) -> None:
        # Arrange
        _seed_history(server, count=2)
        poller = _poller(server, clock, fake_redis, settings, callback)
        task = asyncio.create_task(poller.start())
        await _run_until(lambda: len(server.requests) >= 1)

        # Act
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

        observed = {"running": poller.is_running, "state": poller.state}

        # Assert
        assert observed[field] == expected

    @pytest.mark.parametrize(
        ("field", "expected"),
        [("timestamps", [T0 + 1]), ("running", False), ("state", IngestionState.STOPPED)],
    )
    async def test_a_consumer_stopping_the_running_loop_ends_start_after_that_delivery(
        self,
        field: str,
        expected: object,
        server: FakeV2TradesServer,
        clock: FakeClock,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
    ) -> None:
        # Arrange
        stopping = StoppingCallback()
        _seed_history(server, count=2)
        poller = _poller(server, clock, fake_redis, settings, stopping)
        stopping.poller = poller
        task = asyncio.create_task(poller.start())
        await _run_until(lambda: len(server.requests) >= 1)
        for offset in range(1, 4):
            server.publish(trade_row(timestamp=T0 + offset, transaction=offset))

        # Act
        await asyncio.wait_for(task, timeout=2.0)

        observed = {
            "timestamps": stopping.timestamps(),
            "running": poller.is_running,
            "state": poller.state,
        }

        # Assert
        assert observed[field] == expected

    @pytest.mark.parametrize(
        ("field", "expected"),
        [("before_closed", False), ("after_closed", True), ("state", IngestionState.STOPPED)],
    )
    async def test_stopping_a_never_started_poller_closes_the_client_it_created(
        self,
        field: str,
        expected: object,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
        callback: RecordingTradeCallback,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        # Arrange
        OwnedClientProbe.created = []
        monkeypatch.setattr(httpx, "AsyncClient", OwnedClientProbe)
        poller = TradePoller(callback, redis=fake_redis, settings=settings)
        (owned,) = OwnedClientProbe.created
        before_closed = owned.is_closed

        # Act
        await poller.stop()
        observed = {
            "before_closed": before_closed,
            "after_closed": owned.is_closed,
            "state": poller.state,
        }

        # Assert
        assert observed[field] == expected

    @pytest.mark.parametrize(
        ("field", "expected"),
        [
            ("seen", [IngestionState.STARTING, IngestionState.RUNNING]),
            ("errors", 2),
            ("state", IngestionState.RUNNING),
            ("boundary", T0 - 1),
        ],
    )
    async def test_a_failing_state_observer_is_logged_and_never_stops_acquisition(
        self,
        field: str,
        expected: object,
        server: FakeV2TradesServer,
        clock: FakeClock,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
        callback: RecordingTradeCallback,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        # Arrange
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

        # Act
        with caplog.at_level(logging.ERROR):
            await poller.run_cycle()
        observed = {
            "seen": observer.seen,
            "errors": caplog.text.count("ingestion state callback failed: state observer exploded"),
            "state": poller.state,
            "boundary": poller.status.boundary_time,
        }

        # Assert
        assert observed[field] == expected


class TestFrozenBoundaryEdges:
    @pytest.mark.parametrize("field", ["timestamps", "retained", "lag", "boundary"])
    async def test_a_stop_during_provisional_delivery_leaves_the_frozen_retention_untouched(
        self,
        field: str,
        server: FakeV2TradesServer,
        clock: FakeClock,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
    ) -> None:
        # Arrange
        stopping = StoppingCallback()
        poller = await _saturated(server, clock, fake_redis, settings, stopping)
        stopping.poller = poller
        retained_before = await fake_redis.zcard(poller.boundary.identities_key)
        lag_before = poller.status.provider_lag_seconds

        # Act
        await poller.run_cycle()
        observed = {
            "timestamps": stopping.timestamps(),
            "retained": await fake_redis.zcard(poller.boundary.identities_key),
            "lag": poller.status.provider_lag_seconds,
            "boundary": poller.status.boundary_time,
        }
        expected = {
            "timestamps": [T0 + 2],
            "retained": retained_before + 1,
            "lag": lag_before,
            "boundary": T0 - 1,
        }

        # Assert
        assert observed[field] == expected[field]

    async def test_consecutive_unconnected_saturated_pages_are_separate_recorded_gaps(
        self,
        server: FakeV2TradesServer,
        clock: FakeClock,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
        callback: RecordingTradeCallback,
    ) -> None:
        # Arrange
        poller = await _saturated(server, clock, fake_redis, settings, callback)
        await poller.run_cycle()
        clock.advance(5)
        for offset in range(6, 10):
            server.publish(trade_row(timestamp=T0 + offset, transaction=100 + offset))
        for transaction in range(110, 128):
            server.publish(trade_row(timestamp=T0 + 10, transaction=transaction))
        await poller.run_cycle()
        clock.advance(600)

        # Act
        await poller.run_cycle()

        gaps = {(event.from_time, event.reason) for event in poller.status.loss_events}
        # Assert
        assert gaps == {
            (T0 - 1, LossReason.HORIZON_EXPIRED),
            (T0 + 5, LossReason.HORIZON_EXPIRED),
        }

    @pytest.mark.parametrize(
        ("field", "expected"),
        [("empty", 1), ("failures", 0), ("state", IngestionState.POSSIBLE_DATA_LOSS)],
    )
    async def test_an_empty_page_during_a_gap_keeps_possible_data_loss_visible(
        self,
        field: str,
        expected: object,
        server: FakeV2TradesServer,
        clock: FakeClock,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
        callback: RecordingTradeCallback,
    ) -> None:
        # Arrange
        poller = await _saturated(server, clock, fake_redis, settings, callback)
        await poller.run_cycle()
        for index in range(0, 22):
            server.retract(synthetic_transaction(index))
        clock.advance(5)

        # Act
        await poller.run_cycle()

        status = poller.status
        observed = {
            "empty": status.counts["empty_responses"],
            "failures": status.consecutive_failures,
            "state": status.state,
        }

        # Assert
        assert observed[field] == expected

    @pytest.mark.parametrize("field", ["gauge", "state", "history"])
    async def test_an_anchor_without_a_reported_checkpoint_skips_the_boundary_gauge(
        self,
        field: str,
        server: FakeV2TradesServer,
        clock: FakeClock,
        fake_redis: FakeAsyncRedis,
        settings: PolymarketSettings,
        callback: RecordingTradeCallback,
    ) -> None:
        # Arrange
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

        # Act
        await poller.run_cycle()
        observed = {
            "gauge": _metric("polymarket_ingest_boundary_timestamp"),
            "state": poller.state,
            "history": poller.status.counts[RowDisposition.ANCHOR_HISTORY.value],
        }
        expected = {"gauge": gauge_before, "state": IngestionState.RUNNING, "history": 2}

        # Assert
        assert observed[field] == expected[field]
