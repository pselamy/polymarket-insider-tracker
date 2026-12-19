"""Offline proof that Polygon requests traverse the guarded transport."""

import json
from collections.abc import Awaitable, Callable, MutableMapping
from pathlib import Path
from typing import Any

import httpx
import pytest
from scripts.e2e_smoke.httpx_guard import Evidence, GuardedTransport
from scripts.e2e_smoke.policy import Budget
from scripts.e2e_smoke.polygon import GuardedPolygonProvider
from web3 import AsyncWeb3


@pytest.mark.asyncio
async def test_polygon_web3_request_is_recorded(tmp_path: Path) -> None:
    async def app(
        _scope: MutableMapping[str, Any],
        _receive: Callable[[], Awaitable[MutableMapping[str, Any]]],
        send: Callable[[MutableMapping[str, Any]], Awaitable[None]],
    ) -> None:
        await send({"type": "http.response.start", "status": 200, "headers": []})
        await send(
            {"type": "http.response.body", "body": b'{"jsonrpc":"2.0","id":1,"result":"0x2"}'}
        )

    url = "https://polygon-rpc.com/"
    guard = GuardedTransport(
        Budget(), Evidence(tmp_path / "e"), url, _test_transport=httpx.ASGITransport(app=app)
    )
    async with httpx.AsyncClient(transport=guard, follow_redirects=False) as client:
        web3 = AsyncWeb3(GuardedPolygonProvider(client, url))
        result = await web3.eth.block_number

    records = (tmp_path / "e" / "attempts.jsonl").read_text().splitlines()
    assert (result, [json.loads(row)["destination"] for row in records]) == (2, ["polygon"])


def test_polygon_disables_ccip() -> None:
    assert GuardedPolygonProvider.global_ccip_read_enabled is False


@pytest.mark.asyncio
async def test_polygon_refuses_batches() -> None:
    async with httpx.AsyncClient() as client:
        provider = GuardedPolygonProvider(client, "https://polygon-rpc.com/")
        with pytest.raises(NotImplementedError):
            await provider.make_batch_request([])
