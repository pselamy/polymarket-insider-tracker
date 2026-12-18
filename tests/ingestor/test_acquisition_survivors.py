"""Offline regression cases for acquisition boundary propagation."""

import asyncio

import httpx
import pytest

from polymarket_insider_tracker.ingestor._http_attempt import RequestAttempt
from polymarket_insider_tracker.ingestor.acquisition import (
    V2PageHttpTransport,
    V2TradesSource,
    V2UnparseableBodyError,
)
from polymarket_insider_tracker.ingestor.source_types import (
    TradesTerminalError,
    TradesTransientError,
)
from polymarket_insider_tracker.ingestor.v2_page import V2PageRequest
from tests.fakes import FakeClock, FakeV2TradesServer, trade_row, v2_row


def test_transport_rejects_credentials_in_url() -> None:
    # Arrange
    client = httpx.AsyncClient()

    # Act / Assert
    with pytest.raises(ValueError, match="must not contain credentials"):
        V2PageHttpTransport(client, url="https://user:pass@example.test")


async def test_decode_failure_records_retry_index() -> None:
    # Arrange
    clock = FakeClock(100.0)
    server = FakeV2TradesServer(clock=clock)
    server.fail_next_raw(b"bad")
    attempts: list[RequestAttempt] = []
    transport = V2PageHttpTransport(
        server.client(), url="https://example.test", clock=clock, on_attempt=attempts.append
    )
    request = V2PageRequest(taker_only=False, start=1, end=2)

    # Act
    with pytest.raises(V2UnparseableBodyError):
        await transport.fetch(request)

    # Assert
    assert attempts[0].attempt == 0


def test_invalid_page_limit_explains_range() -> None:
    # Arrange
    client = httpx.AsyncClient()

    # Act / Assert
    with pytest.raises(ValueError, match="max_pages must be between 1 and 20"):
        V2TradesSource(client, url="https://example.test", coverage="all", max_pages=0)


async def test_default_budget_uses_injected_clock_and_sleep(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Arrange
    real_sleep = asyncio.sleep

    async def bounded_sleep(seconds: float) -> None:
        if seconds >= 1:
            raise RuntimeError("unexpected real budget sleep")
        await real_sleep(seconds)

    monkeypatch.setattr(asyncio, "sleep", bounded_sleep)
    clock = FakeClock(100.0)
    server = FakeV2TradesServer(clock=clock)
    for _ in range(30):
        server.fail_next_raw(b"bad")
    source = V2TradesSource(
        server.client(),
        url="https://example.test",
        coverage="all",
        clock=clock,
        sleeper=clock.sleep,
        random_source=lambda: 0.0,
        max_retries=30,
    )

    # Act
    await source.fetch_primary(boundary_time=None, horizon_seconds=60)

    # Assert
    assert 10.0 in clock.sleeps


async def test_walk_uses_injected_clock_for_page_timestamp() -> None:
    # Arrange
    clock = FakeClock(100.0)
    server = FakeV2TradesServer(clock=clock)
    source = V2TradesSource(
        server.client(), url="https://example.test", coverage="all", clock=clock
    )

    # Act
    page = await source.fetch_primary(boundary_time=None, horizon_seconds=60)

    # Assert
    assert page.received_at == 100.0


async def test_source_max_pages_limits_walk() -> None:
    # Arrange
    clock = FakeClock(100.0)
    server = FakeV2TradesServer(clock=clock, page_size=1)
    server.publish(v2_row(trade_row(timestamp=99, transaction=1)))
    server.publish(v2_row(trade_row(timestamp=98, transaction=2)))
    source = V2TradesSource(
        server.client(), url="https://example.test", coverage="all", clock=clock, max_pages=1
    )

    # Act
    await source.fetch_primary(boundary_time=None, horizon_seconds=60)

    # Assert
    assert len(server.requests) == 1


@pytest.mark.parametrize("status,error", [(503, TradesTransientError), (404, TradesTerminalError)])
async def test_source_preserves_http_error_message(status: int, error: type[Exception]) -> None:
    # Arrange
    def reply(request: httpx.Request) -> httpx.Response:
        return httpx.Response(status, request=request)

    client = httpx.AsyncClient(transport=httpx.MockTransport(reply))
    source = V2TradesSource(client, url="https://example.test", coverage="all", max_retries=0)

    # Act
    with pytest.raises(error) as raised:
        await source.fetch_primary(boundary_time=None, horizon_seconds=60)

    # Assert
    assert f"HTTP {status}" in str(raised.value)
