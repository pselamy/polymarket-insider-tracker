"""Offline evidence retention for physical requests and refused starts."""

import asyncio
import hashlib
import json
from contextlib import suppress
from pathlib import Path

import httpx
import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from scripts.spec004_evidence.t027_budget import RequestBudget
from scripts.spec004_evidence.t027_receipts import BODIES, INDEX, recording_client, verify_index

URL = "https://data-api.polymarket.com/v2/trades"


def records(path: Path) -> list[dict[str, object]]:
    return [json.loads(line) for line in (path / INDEX).read_text().splitlines()]


async def send(path: Path, outcomes: list[bytes | None]) -> None:
    budget = RequestBudget(path, "capture", create=True, clock=lambda: 100)
    pending = iter(outcomes)

    def respond(request: httpx.Request) -> httpx.Response:
        body = next(pending)
        if body is None:
            raise httpx.ReadTimeout("timeout", request=request)
        return httpx.Response(503, content=body)

    inner = httpx.AsyncClient(transport=httpx.MockTransport(respond))
    async with recording_client(inner, path, budget) as client:
        for _ in outcomes:
            with suppress(httpx.ReadTimeout):
                await client.get(URL, params={"limit": "1000"})


@settings(max_examples=20, deadline=None)
@given(outcomes=st.lists(st.one_of(st.binary(max_size=100), st.none()), min_size=1, max_size=8))
def test_every_attempt_has_one_record(
    tmp_path_factory: pytest.TempPathFactory, outcomes: list[bytes | None]
) -> None:
    # Arrange
    path = tmp_path_factory.mktemp("attempts")
    # Act
    asyncio.run(send(path, outcomes))
    # Assert
    assert len(records(path)) == len(outcomes)


@settings(max_examples=20, deadline=None)
@given(outcomes=st.lists(st.binary(max_size=100), min_size=1, max_size=8))
def test_body_names_are_hashes(
    tmp_path_factory: pytest.TempPathFactory, outcomes: list[bytes]
) -> None:
    # Arrange
    path = tmp_path_factory.mktemp("bodies")
    # Act
    asyncio.run(send(path, list(outcomes)))
    # Assert
    assert all(
        p.name == hashlib.sha256(p.read_bytes()).hexdigest() for p in (path / BODIES).iterdir()
    )


@settings(max_examples=20, deadline=None)
@given(outcomes=st.lists(st.one_of(st.binary(max_size=50), st.none()), max_size=8))
def test_records_match_ledger(
    tmp_path_factory: pytest.TempPathFactory, outcomes: list[bytes | None]
) -> None:
    # Arrange
    path = tmp_path_factory.mktemp("ledger")
    # Act
    asyncio.run(send(path, outcomes))
    # Assert
    assert verify_index(path) == []


def test_corrupt_body_is_detected(tmp_path: Path) -> None:
    # Arrange
    asyncio.run(send(tmp_path, [b"original"]))
    next((tmp_path / BODIES).iterdir()).write_bytes(b"corrupt")
    # Act
    errors = verify_index(tmp_path)
    # Assert
    assert errors


def test_refusal_is_recorded_without_a_ledger_entry(tmp_path: Path) -> None:
    # Arrange
    async def exercise() -> None:
        budget = RequestBudget(tmp_path, "capture", create=True, clock=lambda: 100)
        inner = httpx.AsyncClient(
            transport=httpx.MockTransport(lambda _request: httpx.Response(200))
        )
        async with recording_client(inner, tmp_path, budget) as client:
            with pytest.raises(ValueError):
                await client.get("https://example.test")

    # Act
    asyncio.run(exercise())
    # Assert
    assert records(tmp_path)[0]["outcome"] == "refused before send" and verify_index(tmp_path) == []


def test_encoded_response_retains_wire_bytes_before_decoding(tmp_path: Path) -> None:
    # Arrange
    import gzip

    raw = gzip.compress(b'{"data": []}')

    async def exercise() -> bytes:
        budget = RequestBudget(tmp_path, "capture", create=True, clock=lambda: 100)
        response = httpx.Response(
            200, headers={"content-encoding": "gzip"}, stream=httpx.ByteStream(raw)
        )
        inner = httpx.AsyncClient(transport=httpx.MockTransport(lambda _request: response))
        async with recording_client(inner, tmp_path, budget) as client:
            return (await client.get(URL, params={"limit": "1000"})).content

    # Act
    decoded = asyncio.run(exercise())
    # Assert
    assert (decoded, (tmp_path / BODIES / hashlib.sha256(raw).hexdigest()).read_bytes()) == (
        b'{"data": []}',
        raw,
    )


def test_restart_refuses_missing_request_record(tmp_path: Path) -> None:
    # Arrange
    budget = RequestBudget(tmp_path, "capture", create=True, clock=lambda: 100)
    asyncio.run(budget(httpx.Request("GET", URL)))
    inner = httpx.AsyncClient(transport=httpx.MockTransport(lambda _request: httpx.Response(200)))
    # Act / Assert
    with pytest.raises(RuntimeError, match="does not match ledger"):
        recording_client(inner, tmp_path, budget)


@settings(max_examples=10, deadline=None)
@given(counts=st.tuples(st.integers(1, 3), st.integers(0, 3), st.integers(0, 3)))
def test_ledger_matches_records_in_each_phase(
    tmp_path_factory: pytest.TempPathFactory, counts: tuple[int, int, int]
) -> None:
    # Arrange
    path = tmp_path_factory.mktemp("phases")

    async def exercise() -> None:
        capture = RequestBudget(path, "capture", create=True, clock=lambda: 100)
        phases = (
            capture,
            RequestBudget(path, "read1", clock=lambda: 101),
            RequestBudget(path, "read2", clock=lambda: 102),
        )
        for budget, count in zip(phases, counts, strict=True):
            inner = httpx.AsyncClient(
                transport=httpx.MockTransport(lambda _request: httpx.Response(200))
            )
            async with recording_client(inner, path, budget) as client:
                for _ in range(count):
                    await client.get(URL, params={"limit": "1000"})

    # Act
    asyncio.run(exercise())
    # Assert
    assert verify_index(path) == []
