"""Assessment persistence must complete when the processing task is cancelled mid-write."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

import pytest
from fakeredis import FakeAsyncRedis
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from polymarket_insider_tracker.storage.database import DatabaseManager
from polymarket_insider_tracker.storage.models import RiskAssessmentModel
from tests.fakes import FakeAlertChannel, FakeEth, make_test_settings, wire_pipeline
from tests.integration._journey_harness import (
    make_sample_trade_event,
    persisted_assessments,
    stamped_volume_market,
)

# The first session serves the wallet/funding write; the second is the pending assessment.
PENDING_ASSESSMENT_SESSION = 2


class _GatedWriteDatabaseManager(DatabaseManager):
    """A manager over the test engine that holds one write open before its commit.

    The chosen session has executed its INSERT but not committed when the gate
    closes, so a cancellation delivered there lands while the write is in flight.
    """

    def __init__(self, engine: AsyncEngine, gated_session: int) -> None:
        super().__init__(
            "postgresql+psycopg://tracker:unused@127.0.0.1:1/unit-tests", async_mode=True
        )
        self.attach_async_engine(engine)
        self.gated_session = gated_session
        self.sessions_opened = 0
        self.write_in_flight = asyncio.Event()
        self.release = asyncio.Event()
        self.fail_after_release = False

    @asynccontextmanager
    async def get_async_session(self) -> AsyncGenerator[AsyncSession, None]:
        self.sessions_opened += 1
        gated = self.sessions_opened == self.gated_session
        async with super().get_async_session() as session:
            yield session
            if gated:
                self.write_in_flight.set()
                await self.release.wait()
                if self.fail_after_release:
                    raise RuntimeError("assessment write failed")


async def _cancel_during_persistence(
    fake_redis: FakeAsyncRedis, async_engine: AsyncEngine
) -> tuple[list[RiskAssessmentModel], FakeAlertChannel]:
    trade = make_sample_trade_event()
    database = _GatedWriteDatabaseManager(async_engine, PENDING_ASSESSMENT_SESSION)
    channel = FakeAlertChannel("discord")
    pipeline = await wire_pipeline(
        make_test_settings(alert_threshold=0.4),
        redis=fake_redis,
        eth=FakeEth(transaction_count=0),
        market=stamped_volume_market(trade),
        db_manager=database,
        channels=[channel],
    )

    processing = asyncio.create_task(pipeline.process_trade(trade))
    await database.write_in_flight.wait()
    processing.cancel()
    # Let the cancellation reach the in-flight write before the database answers.
    await asyncio.sleep(0)
    database.release.set()

    with pytest.raises(asyncio.CancelledError):
        await processing

    rows = await persisted_assessments(async_engine)
    return list(rows), channel


async def test_cancelled_trade_persists_unrecorded_disposition(
    fake_redis: FakeAsyncRedis, async_engine: AsyncEngine
) -> None:
    # Arrange
    engine = async_engine

    # Act
    rows, _ = await _cancel_during_persistence(fake_redis, engine)

    # Assert
    assert [row.delivery_disposition for row in rows] == ["unrecorded"]


async def test_cancelled_trade_persists_alert_decision(
    fake_redis: FakeAsyncRedis, async_engine: AsyncEngine
) -> None:
    # Arrange
    engine = async_engine

    # Act
    rows, _ = await _cancel_during_persistence(fake_redis, engine)

    # Assert
    assert rows[0].should_alert is True


async def test_cancelled_trade_does_not_deliver(
    fake_redis: FakeAsyncRedis, async_engine: AsyncEngine
) -> None:
    # Arrange
    engine = async_engine

    # Act
    _, channel = await _cancel_during_persistence(fake_redis, engine)

    # Assert
    assert channel.deliveries == []


async def test_cancelled_trade_reports_late_assessment_write_failure(
    fake_redis: FakeAsyncRedis, async_engine: AsyncEngine
) -> None:
    # Arrange
    trade = make_sample_trade_event()
    database = _GatedWriteDatabaseManager(async_engine, PENDING_ASSESSMENT_SESSION)
    database.fail_after_release = True
    pipeline = await wire_pipeline(
        make_test_settings(alert_threshold=0.4),
        redis=fake_redis,
        eth=FakeEth(transaction_count=0),
        market=stamped_volume_market(trade),
        db_manager=database,
        channels=[FakeAlertChannel("discord")],
    )

    # Act
    processing = asyncio.create_task(pipeline.process_trade(trade))
    await database.write_in_flight.wait()
    processing.cancel()
    await asyncio.sleep(0)
    database.release.set()
    with pytest.raises(asyncio.CancelledError):
        await processing

    # Assert
    assert (
        pipeline.stats.last_error
        == "Durable write failed after cancellation: assessment write failed"
    )
