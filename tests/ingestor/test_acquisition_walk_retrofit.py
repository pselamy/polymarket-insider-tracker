"""Offline contracts for source-to-walk configuration."""

import pytest

from polymarket_insider_tracker.ingestor._http_attempt import RequestAttempt
from polymarket_insider_tracker.ingestor.acquisition import (
    ProofCheck,
    V2TradesSource,
    make_trades_source,
)
from tests.fakes import CountingBudget, FakeClock, FakeV2TradesServer, trade_row, v2_row

NOW = 1_788_983_720


async def test_proof_factory_receives_cycle_cutoff() -> None:
    # Arrange
    clock = FakeClock(float(NOW))
    server = FakeV2TradesServer(clock=clock)
    observed: list[int] = []
    source = V2TradesSource(
        server.client(), url="https://example.test", coverage="all", clock=clock
    )

    def proof(cutoff: int) -> ProofCheck:
        observed.append(cutoff)
        return lambda _: True

    # Act
    await source.fetch_primary(boundary_time=None, horizon_seconds=600, proof=proof)

    # Assert
    assert observed == [NOW]


async def test_proof_stops_walk_after_first_page() -> None:
    # Arrange
    clock = FakeClock(float(NOW))
    server = FakeV2TradesServer(clock=clock, page_size=1)
    server.publish(v2_row(trade_row(timestamp=NOW - 1, transaction=1)))
    server.publish(v2_row(trade_row(timestamp=NOW - 2, transaction=2)))
    source = V2TradesSource(
        server.client(), url="https://example.test", coverage="all", clock=clock
    )

    # Act
    await source.fetch_primary(
        boundary_time=None, horizon_seconds=600, proof=lambda _: lambda _: True
    )

    # Assert
    assert len(server.requests) == 1


async def test_supplied_budget_is_used_for_each_page() -> None:
    # Arrange
    clock = FakeClock(float(NOW))
    server = FakeV2TradesServer(clock=clock)
    budget = CountingBudget(clock=clock, sleep=clock.sleep)
    source = V2TradesSource(
        server.client(), url="https://example.test", coverage="all", clock=clock, budget=budget
    )

    # Act
    await source.fetch_primary(boundary_time=None, horizon_seconds=600)

    # Assert
    assert budget.acquires == 1


async def test_factory_passes_attempt_callback_to_source() -> None:
    # Arrange
    clock = FakeClock(float(NOW))
    server = FakeV2TradesServer(clock=clock)
    attempts: list[RequestAttempt] = []
    source = make_trades_source(
        server.client(),
        url="https://example.test",
        coverage="all",
        clock=clock,
        on_attempt=attempts.append,
    )

    # Act
    await source.fetch_primary(boundary_time=None, horizon_seconds=600)

    # Assert
    assert len(attempts) == 1


async def test_factory_passes_taker_only_coverage_to_walk() -> None:
    # Arrange
    clock = FakeClock(float(NOW))
    server = FakeV2TradesServer(clock=clock)
    server.publish(v2_row(trade_row(timestamp=NOW - 1, transaction=1)), taker=False)
    source = make_trades_source(
        server.client(), url="https://example.test", coverage="taker-only", clock=clock
    )

    # Act
    page = await source.fetch_primary(boundary_time=None, horizon_seconds=600)

    # Assert
    assert page.rows == ()


async def test_second_cycle_digest_excludes_previous_response() -> None:
    # Arrange
    import hashlib

    clock = FakeClock(float(NOW))
    server = FakeV2TradesServer(clock=clock)
    source = V2TradesSource(
        server.client(),
        url="https://example.test",
        coverage="all",
        clock=clock,
        sleeper=clock.sleep,
    )
    await source.fetch_primary(boundary_time=None, horizon_seconds=600)

    # Act
    page = await source.fetch_primary(boundary_time=None, horizon_seconds=600)

    # Assert
    assert page.body_sha256 == hashlib.sha256(server.served_bodies[-1]).hexdigest()


async def test_source_request_window_uses_explicit_reference_time() -> None:
    # Arrange
    clock = FakeClock(float(NOW))
    server = FakeV2TradesServer(clock=clock)
    source = V2TradesSource(
        server.client(), url="https://example.test", coverage="all", clock=clock
    )
    await source.fetch_primary(boundary_time=None, horizon_seconds=600)

    # Act
    count = source.requests_in_window(float(NOW + 10))

    # Assert
    assert count == 0


async def test_factory_uses_supplied_retry_clock_and_randomness() -> None:
    # Arrange
    import httpx

    clock = FakeClock(float(NOW))
    attempts = 0

    def reply(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            return httpx.Response(503, request=request)
        return httpx.Response(
            200,
            json={"data": [], "pagination": {"next_cursor": None, "has_more": False}},
            request=request,
        )

    client = httpx.AsyncClient(transport=httpx.MockTransport(reply))
    source = make_trades_source(
        client,
        url="https://example.test",
        coverage="all",
        clock=clock,
        sleeper=clock.sleep,
        random_source=lambda: 0.25,
    )

    # Act
    await source.fetch_primary(boundary_time=None, horizon_seconds=600)

    # Assert
    assert clock.sleeps == [0.25]


@pytest.mark.parametrize("has_page,expected", [(True, 42.0), (False, float(NOW))])
async def test_combined_page_preserves_observation_time(
    has_page: bool, expected: float, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Arrange
    from polymarket_insider_tracker.ingestor.v2_page import V2Page, V2PageRequest, V2Pagination

    clock = FakeClock(float(NOW))
    server = FakeV2TradesServer(clock=clock)
    source = V2TradesSource(
        server.client(), url="https://example.test", coverage="all", clock=clock
    )
    request = V2PageRequest(taker_only=False, start=1, end=2)
    pages = (V2Page(request, (), V2Pagination(None, False), 42.0),) if has_page else ()

    async def walk(**_kwargs: object) -> tuple[V2Page, ...]:
        return pages

    monkeypatch.setattr(source, "_walk", walk)

    # Act
    result = await source.fetch_primary(boundary_time=None, horizon_seconds=60)

    # Assert
    assert result.received_at == expected
