"""Direct contracts for the acquisition source's no-op recovery page."""

import asyncio
import hashlib

from hypothesis import given
from hypothesis import strategies as st

from polymarket_insider_tracker.ingestor.acquisition import V2TradesSource
from polymarket_insider_tracker.ingestor.source_types import (
    ResponseHeaders,
    TradesPage,
    TradesRequest,
)
from tests.fakes import FakeClock, FakeV2TradesServer


async def _recovery(start: int, end: int, coverage: str = "all") -> TradesPage:
    clock = FakeClock(1_788_983_720.0)
    server = FakeV2TradesServer(clock=clock)
    source = V2TradesSource(
        server.client(), url="https://example.test/trades", coverage=coverage, clock=clock
    )
    return await source.fetch_recovery(
        TradesRequest(offset=10, taker_only=True, start=start, end=end)
    )


@given(
    start=st.integers(min_value=0, max_value=10**9), end=st.integers(min_value=0, max_value=10**9)
)
def test_recovery_preserves_time_bounds(start: int, end: int) -> None:
    # Arrange
    # Act
    page = asyncio.run(_recovery(start, end))
    # Assert
    assert (page.request.start, page.request.end) == (start, end)


async def test_recovery_has_no_rows() -> None:
    # Arrange
    # Act
    page = await _recovery(1, 2)
    # Assert
    assert page.rows == ()


async def test_recovery_has_no_attempts() -> None:
    # Arrange
    # Act
    page = await _recovery(1, 2)
    # Assert
    assert page.attempts == 0


async def test_recovery_uses_empty_body_digest() -> None:
    # Arrange
    # Act
    page = await _recovery(1, 2)
    # Assert
    assert page.body_sha256 == hashlib.sha256(b"").hexdigest()


async def test_recovery_has_no_cache_headers() -> None:
    # Arrange
    # Act
    page = await _recovery(1, 2)
    # Assert
    assert page.headers == ResponseHeaders(cache_control=None, cf_cache_status=None, age=None)


async def test_recovery_uses_source_coverage() -> None:
    # Arrange
    # Act
    page = await _recovery(1, 2, "taker-only")
    # Assert
    assert page.request.taker_only is True


async def test_recovery_resets_offset() -> None:
    # Arrange
    # Act
    page = await _recovery(1, 2)
    # Assert
    assert page.request.offset == 0


async def test_recovery_uses_current_clock() -> None:
    # Arrange
    # Act
    page = await _recovery(1, 2)
    # Assert
    assert page.received_at == 1_788_983_720.0


async def test_recovery_reports_success_status() -> None:
    # Arrange
    # Act
    page = await _recovery(1, 2)
    # Assert
    assert page.http_status == 200


async def test_primary_uses_boundary_and_horizon_for_start() -> None:
    # Arrange
    clock = FakeClock(1_788_983_720.0)
    server = FakeV2TradesServer(clock=clock)
    source = V2TradesSource(
        server.client(), url="https://example.test/trades", coverage="all", clock=clock
    )

    # Act
    page = await source.fetch_primary(boundary_time=1000, horizon_seconds=300)

    # Assert
    assert page.request.start == 700


async def test_primary_carries_attempt_count() -> None:
    # Arrange
    clock = FakeClock(1_788_983_720.0)
    server = FakeV2TradesServer(clock=clock)
    source = V2TradesSource(
        server.client(), url="https://example.test/trades", coverage="all", clock=clock
    )
    await source.fetch_primary(boundary_time=None, horizon_seconds=600)
    clock.advance(5)

    # Act
    page = await source.fetch_primary(boundary_time=None, horizon_seconds=600)

    # Assert
    assert page.attempts == 1
