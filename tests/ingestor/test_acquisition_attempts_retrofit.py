"""Offline attempt-accounting contracts for the acquisition transport."""

import httpx
import pytest

from polymarket_insider_tracker.ingestor._http_attempt import RequestAttempt
from polymarket_insider_tracker.ingestor.acquisition import V2PageHttpTransport
from polymarket_insider_tracker.ingestor.v2_page import V2PageRequest, V2TerminalError
from tests.fakes import FakeClock, FakeV2TradesServer


async def test_attempt_indices_reset_when_request_changes() -> None:
    # Arrange
    clock = FakeClock(100.0)
    server = FakeV2TradesServer(clock=clock)
    attempts: list[RequestAttempt] = []
    transport = V2PageHttpTransport(
        server.client(), url="https://example.test/trades", clock=clock, on_attempt=attempts.append
    )
    first = V2PageRequest(taker_only=False, start=1, end=2)
    other = V2PageRequest(taker_only=False, start=1, end=3)

    # Act
    for request in (first, first, first, other, other):
        await transport.fetch(request)

    # Assert
    assert [attempt.attempt for attempt in attempts] == [0, 1, 2, 0, 1]


@pytest.mark.parametrize("field,expected", [("outcome", "success"), ("status", 200), ("at", 100.0)])
async def test_success_attempt_records_transport_metadata(field: str, expected: object) -> None:
    # Arrange
    clock = FakeClock(100.0)
    server = FakeV2TradesServer(clock=clock)
    attempts: list[RequestAttempt] = []
    transport = V2PageHttpTransport(
        server.client(), url="https://example.test/trades", clock=clock, on_attempt=attempts.append
    )

    # Act
    await transport.fetch(V2PageRequest(taker_only=False, start=1, end=2))

    # Assert
    assert getattr(attempts[0], field) == expected


async def test_request_window_uses_explicit_reference_time() -> None:
    # Arrange
    clock = FakeClock(100.0)
    server = FakeV2TradesServer(clock=clock)
    transport = V2PageHttpTransport(server.client(), url="https://example.test/trades", clock=clock)
    await transport.fetch(V2PageRequest(taker_only=False, start=1, end=2))

    # Act
    count = transport.requests_in_window(110.0)

    # Assert
    assert count == 0


async def test_terminal_error_keeps_http_status_message() -> None:
    # Arrange
    def reply(request: httpx.Request) -> httpx.Response:
        return httpx.Response(404, request=request)

    client = httpx.AsyncClient(transport=httpx.MockTransport(reply))
    transport = V2PageHttpTransport(client, url="https://example.test/trades")

    # Act
    with pytest.raises(V2TerminalError) as raised:
        await transport.fetch(V2PageRequest(taker_only=False, start=1, end=2))

    # Assert
    assert "HTTP 404" in str(raised.value)


@pytest.mark.parametrize("kind", ["unparseable", "timeout"])
@pytest.mark.parametrize("field,expected", [("message", "provider unavailable"), ("delay", 3.5)])
async def test_transient_error_preserves_details(
    kind: str, field: str, expected: object, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Arrange
    from typing import cast

    from polymarket_insider_tracker.ingestor._http_attempt import (
        AttemptTransientError,
        HttpAttempts,
        TransientKind,
    )
    from polymarket_insider_tracker.ingestor.v2_page import V2TransientError

    def fail_decode(*_args: object, **_kwargs: object) -> object:
        raise AttemptTransientError(
            "provider unavailable",
            status=503,
            kind=cast(TransientKind, kind),
            retry_after_seconds=3.5,
        )

    monkeypatch.setattr(HttpAttempts, "decode", fail_decode)
    clock = FakeClock(100.0)
    server = FakeV2TradesServer(clock=clock)
    transport = V2PageHttpTransport(server.client(), url="https://example.test", clock=clock)

    # Act
    with pytest.raises(V2TransientError) as raised:
        await transport.fetch(V2PageRequest(taker_only=False, start=1, end=2))
    values = {"message": str(raised.value), "delay": raised.value.retry_after_seconds}

    # Assert
    assert values[field] == expected
