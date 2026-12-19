"""Verify a real acquisition retry crosses the attempt guard each time."""

import json
from collections.abc import Awaitable, Callable, MutableMapping
from pathlib import Path
from typing import Any

import httpx
import pytest
from scripts.e2e_smoke.httpx_guard import Evidence, GuardedTransport
from scripts.e2e_smoke.policy import Budget

from polymarket_insider_tracker.ingestor.acquisition import V2PageHttpTransport
from polymarket_insider_tracker.ingestor.v2_cursor_walk import CursorWalk


@pytest.mark.asyncio
async def test_acquisition_retry_records_each_physical_attempt(tmp_path: Path) -> None:
    seen: list[int] = []

    async def app(
        _scope: MutableMapping[str, Any],
        _receive: Callable[[], Awaitable[MutableMapping[str, Any]]],
        send: Callable[[MutableMapping[str, Any]], Awaitable[None]],
    ) -> None:
        seen.append(1)
        status = 503 if len(seen) == 1 else 200
        body = b'{"data":[],"pagination":{"next_cursor":null,"has_more":false}}'
        await send({"type": "http.response.start", "status": status, "headers": []})
        await send({"type": "http.response.body", "body": body})

    async def no_wait(_seconds: float) -> None:
        pass

    directory = tmp_path / "evidence"
    guard = GuardedTransport(
        Budget(),
        Evidence(directory),
        "https://polygon-rpc.com/",
        _test_transport=httpx.ASGITransport(app=app),
    )
    url = "https://data-api.polymarket.com/v2/trades"
    async with httpx.AsyncClient(transport=guard) as client:
        walk = CursorWalk(V2PageHttpTransport(client, url=url), sleeper=no_wait)
        await walk.run(taker_only=False, start=1, end=2)

    records = [json.loads(line) for line in (directory / "attempts.jsonl").read_text().splitlines()]
    assert [record["status"] for record in records] == [503, 200]
