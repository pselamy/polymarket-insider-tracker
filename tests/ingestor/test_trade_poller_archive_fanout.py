"""Archive-enabled TradePoller fan-out isolation matrix."""

from __future__ import annotations

import asyncio

import pytest
from fakeredis import FakeAsyncRedis

from polymarket_insider_tracker.config import PolymarketSettings
from polymarket_insider_tracker.ingestor.models import TradeEvent
from polymarket_insider_tracker.ingestor.trade_poller import TradePoller
from polymarket_insider_tracker.ingestor.trade_rows import TradeObservation
from tests.fakes import FakeClock, FakeTradesServer, make_test_settings, trade_row
from tests.fakes.trades import synthetic_wallet
from tests.ingestor._poller_harness import RecordingTradeCallback, build_poller, seed_history

T0 = 1_788_983_720


class SlowMonitor:
    """Blocks inside monitor until released; proves tape credit is not HOL-blocked."""

    def __init__(self) -> None:
        self.trades: list[TradeEvent] = []
        self.entered = asyncio.Event()
        self.release = asyncio.Event()

    async def __call__(self, trade: TradeEvent) -> None:
        self.trades.append(trade)
        self.entered.set()
        await self.release.wait()


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock(float(T0))


@pytest.fixture
def server(clock: FakeClock) -> FakeTradesServer:
    return FakeTradesServer(clock=clock)


@pytest.fixture
def settings() -> PolymarketSettings:
    return make_test_settings(trades_url="https://trades.invalid/trades").polymarket


class RecordingArchive:
    def __init__(self, *, succeed: bool = True) -> None:
        self.observations: list[TradeObservation] = []
        self.succeed = succeed

    async def __call__(self, observation: TradeObservation) -> bool:
        self.observations.append(observation)
        return self.succeed


class FailingMonitor(RecordingTradeCallback):
    async def __call__(self, trade: TradeEvent) -> None:
        self.trades.append(trade)
        raise RuntimeError("monitor boom")


async def test_archive_happy_path_credits_after_insert(
    server: FakeTradesServer,
    clock: FakeClock,
    fake_redis: FakeAsyncRedis,
    settings: PolymarketSettings,
) -> None:
    seed_history(server, count=3, newest=T0 - 1)
    callback = RecordingTradeCallback()
    archive = RecordingArchive()
    poller = build_poller(server, clock, fake_redis, settings, callback, archive_write=archive)
    await poller.run_cycle()
    clock.advance(5)
    server.publish(trade_row(timestamp=T0 + 1, transaction=11, wallet=1))
    await poller.run_cycle()
    await poller._drain_monitor_tasks()
    assert len(archive.observations) == 1
    assert archive.observations[0].raw_row is not None
    assert callback.timestamps() == [T0 + 1]
    assert archive.observations[0].identity in poller.boundary.window


async def test_archive_fail_still_invokes_monitor_without_retain(
    server: FakeTradesServer,
    clock: FakeClock,
    fake_redis: FakeAsyncRedis,
    settings: PolymarketSettings,
) -> None:
    seed_history(server, count=3, newest=T0 - 1)
    callback = RecordingTradeCallback()
    archive = RecordingArchive(succeed=False)
    holder: list[TradePoller] = []

    async def sleeper(delay: float) -> None:
        await holder[0].stop()
        await clock.sleep(delay)

    poller = build_poller(
        server,
        clock,
        fake_redis,
        settings,
        callback,
        archive_write=archive,
        sleeper=sleeper,
    )
    holder.append(poller)
    await poller.run_cycle()
    clock.advance(5)
    server.publish(trade_row(timestamp=T0 + 2, transaction=12, wallet=2))
    await poller.run_cycle()
    await poller._drain_monitor_tasks()
    assert len(callback.trades) == 1
    assert callback.trades[0].wallet_address == synthetic_wallet(2)
    assert all(obs.identity not in poller.boundary.window for obs in archive.observations)
    assert poller.boundary.checkpoint is not None
    assert poller.boundary.checkpoint.boundary_time == T0 - 1


async def test_monitor_fail_after_archive_ok_still_retains(
    server: FakeTradesServer,
    clock: FakeClock,
    fake_redis: FakeAsyncRedis,
    settings: PolymarketSettings,
) -> None:
    seed_history(server, count=3, newest=T0 - 1)
    callback = FailingMonitor()
    archive = RecordingArchive()
    poller = build_poller(server, clock, fake_redis, settings, callback, archive_write=archive)
    await poller.run_cycle()
    clock.advance(5)
    server.publish(trade_row(timestamp=T0 + 3, transaction=13, wallet=3))
    await poller.run_cycle()
    assert len(archive.observations) == 1
    assert archive.observations[0].identity in poller.boundary.window
    await poller._drain_monitor_tasks()


async def test_slow_monitor_does_not_block_archive_credit_or_page_advance(
    server: FakeTradesServer,
    clock: FakeClock,
    fake_redis: FakeAsyncRedis,
    settings: PolymarketSettings,
) -> None:
    seed_history(server, count=3, newest=T0 - 1)
    callback = SlowMonitor()
    archive = RecordingArchive()
    poller = build_poller(server, clock, fake_redis, settings, callback, archive_write=archive)
    await poller.run_cycle()
    clock.advance(10)
    server.publish(trade_row(timestamp=T0 + 5, transaction=15, wallet=5))
    server.publish(trade_row(timestamp=T0 + 6, transaction=16, wallet=6))
    await asyncio.wait_for(poller.run_cycle(), timeout=1.0)
    assert len(archive.observations) == 2
    assert all(obs.identity in poller.boundary.window for obs in archive.observations)
    assert poller.boundary.checkpoint is not None
    assert poller.boundary.checkpoint.boundary_time == T0 + 6
    await asyncio.wait_for(callback.entered.wait(), timeout=1.0)
    assert len(callback.trades) >= 1
    callback.release.set()
    await poller._drain_monitor_tasks()
    assert len(callback.trades) == 2


async def test_bounded_monitor_queue_keeps_archive_credit_under_storm(
    server: FakeTradesServer,
    clock: FakeClock,
    fake_redis: FakeAsyncRedis,
    settings: PolymarketSettings,
) -> None:
    seed_history(server, count=3, newest=T0 - 1)
    callback = SlowMonitor()
    archive = RecordingArchive()
    poller = build_poller(
        server,
        clock,
        fake_redis,
        settings,
        callback,
        archive_write=archive,
        monitor_worker_count=1,
        monitor_queue_max=2,
    )
    await poller.run_cycle()
    clock.advance(30)
    for offset in range(10):
        server.publish(
            trade_row(timestamp=T0 + 10 + offset, transaction=100 + offset, wallet=100 + offset)
        )
    await asyncio.wait_for(poller.run_cycle(), timeout=1.0)
    assert len(archive.observations) == 10
    assert poller.boundary.checkpoint is not None
    assert poller.boundary.checkpoint.boundary_time == T0 + 19
    assert len(poller._monitor_workers) == 1
    assert poller.status.counts["monitor_queue_dropped"] >= 1
    callback.release.set()
    await poller._drain_monitor_tasks()


async def test_monitor_only_default_retains_after_monitor(
    server: FakeTradesServer,
    clock: FakeClock,
    fake_redis: FakeAsyncRedis,
    settings: PolymarketSettings,
) -> None:
    seed_history(server, count=3, newest=T0 - 1)
    callback = RecordingTradeCallback()
    poller = build_poller(server, clock, fake_redis, settings, callback)
    await poller.run_cycle()
    clock.advance(5)
    server.publish(trade_row(timestamp=T0 + 4, transaction=14, wallet=4))
    await poller.run_cycle()
    assert callback.timestamps() == [T0 + 4]
    assert len(poller.boundary.window) >= 1
