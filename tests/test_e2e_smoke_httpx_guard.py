"""Offline tests for the HTTPX portion of the smoke evidence guard."""

import hashlib
import json
from pathlib import Path

import httpx
import pytest
from scripts.e2e_smoke.httpx_guard import Evidence, GuardedTransport
from scripts.e2e_smoke.policy import Budget, Refused

POLYGON = "https://polygon-rpc.com/"


@pytest.mark.asyncio
async def test_guard_records_response_and_hashes(tmp_path: Path) -> None:
    transport = httpx.MockTransport(lambda _request: httpx.Response(200, content=b"result"))
    evidence = Evidence(tmp_path / "evidence")
    guard = GuardedTransport(Budget(), evidence, POLYGON, _test_transport=transport)
    async with httpx.AsyncClient(transport=guard) as client:
        await client.get("https://gamma-api.polymarket.com/markets")

    record = json.loads((tmp_path / "evidence" / "attempts.jsonl").read_text())
    digest = hashlib.sha256(b"result").hexdigest()
    assert (
        record["status"],
        record["request_sha256"],
        record["response_sha256"],
        (tmp_path / "evidence" / digest).read_bytes(),
    ) == (200, hashlib.sha256(b"").hexdigest(), digest, b"result")


@pytest.mark.asyncio
async def test_guard_refuses_unlisted_host_before_transport(tmp_path: Path) -> None:
    transport = httpx.MockTransport(lambda _request: pytest.fail("unexpected send"))
    guard = GuardedTransport(
        Budget(), Evidence(tmp_path / "evidence"), POLYGON, _test_transport=transport
    )

    async with httpx.AsyncClient(transport=guard) as client:
        with pytest.raises(Refused):
            await client.get("https://example.com/")


@pytest.mark.asyncio
async def test_guard_refuses_non_json_rpc_polygon_post(tmp_path: Path) -> None:
    transport = httpx.MockTransport(lambda _request: pytest.fail("unexpected send"))
    guard = GuardedTransport(
        Budget(), Evidence(tmp_path / "evidence"), POLYGON, _test_transport=transport
    )

    async with httpx.AsyncClient(transport=guard) as client:
        with pytest.raises(Refused, match="JSON-RPC"):
            await client.post(POLYGON, content=b"not json")


@pytest.mark.asyncio
async def test_guard_records_transport_failure(tmp_path: Path) -> None:
    def fail(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("offline", request=request)

    guard = GuardedTransport(
        Budget(),
        Evidence(tmp_path / "evidence"),
        POLYGON,
        _test_transport=httpx.MockTransport(fail),
    )
    async with httpx.AsyncClient(transport=guard) as client:
        with pytest.raises(httpx.ConnectError):
            await client.get("https://gamma-api.polymarket.com/markets")

    record = json.loads((tmp_path / "evidence" / "attempts.jsonl").read_text())
    assert record["error"] == "ConnectError"


@pytest.mark.asyncio
async def test_guard_refuses_redirect_to_unlisted_host(tmp_path: Path) -> None:
    transport = httpx.MockTransport(
        lambda _request: httpx.Response(302, headers={"Location": "https://example.com/"})
    )
    guard = GuardedTransport(
        Budget(), Evidence(tmp_path / "evidence"), POLYGON, _test_transport=transport
    )

    async with httpx.AsyncClient(transport=guard, follow_redirects=True) as client:
        with pytest.raises(Refused):
            await client.get("https://gamma-api.polymarket.com/markets")


def test_production_transport_has_no_retries(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    options: list[dict[str, object]] = []
    constructor = httpx.AsyncHTTPTransport

    def record_transport(**kwargs: object) -> httpx.AsyncBaseTransport:
        options.append(kwargs)
        return constructor()

    monkeypatch.setattr(httpx, "AsyncHTTPTransport", record_transport)
    GuardedTransport(Budget(), Evidence(tmp_path / "evidence"), POLYGON)

    assert options == [{"retries": 0, "http1": True, "http2": False, "trust_env": False}]


def test_journal_exports_unfinished_attempt_after_restart(tmp_path: Path) -> None:
    from scripts.e2e_smoke.journal import Journal

    directory = tmp_path / "evidence"
    evidence = Evidence(directory)
    evidence.journal.begin({"destination": "gamma", "error": "interrupted"})

    Journal.export(directory)

    assert json.loads((directory / "attempts.jsonl").read_text()) == {
        "destination": "gamma",
        "error": "interrupted",
    }
