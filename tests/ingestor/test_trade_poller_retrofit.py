"""Additional evidence for poller failure reporting."""

import pytest
from fakeredis import FakeAsyncRedis

from tests.fakes import FakeClock, FakeV2TradesServer, make_test_settings, server_error
from tests.ingestor._poller_harness import RecordingTradeCallback, build_poller


async def test_consecutive_failed_cycles_accumulate(fake_redis: FakeAsyncRedis) -> None:
    # Arrange
    clock = FakeClock(1_788_983_720.0)
    server = FakeV2TradesServer(clock=clock)
    poller = build_poller(
        server, clock, fake_redis, make_test_settings().polymarket, RecordingTradeCallback()
    )
    server.fail_next(server_error(503), times=10)

    # Act
    await poller.run_cycle()
    await poller.run_cycle()

    # Assert
    assert poller.status.consecutive_failures == 2


async def test_failed_cycle_logs_the_sanitized_error(
    fake_redis: FakeAsyncRedis, caplog: pytest.LogCaptureFixture
) -> None:
    # Arrange
    clock = FakeClock(1_788_983_720.0)
    server = FakeV2TradesServer(clock=clock)
    poller = build_poller(
        server, clock, fake_redis, make_test_settings().polymarket, RecordingTradeCallback()
    )
    server.fail_next(server_error(503), times=5)

    # Act
    await poller.run_cycle()

    # Assert
    assert any(
        record.getMessage().startswith("acquisition cycle failed: transient failure (HTTP 503)")
        for record in caplog.records
    )
