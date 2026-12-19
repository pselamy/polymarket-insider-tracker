"""Exercise complete attempt budgets through an offline ASGI transport."""

from collections.abc import Awaitable, Callable, MutableMapping
from pathlib import Path
from typing import Any

import httpx
import pytest
from scripts.e2e_smoke.httpx_guard import Evidence, GuardedTransport
from scripts.e2e_smoke.policy import CAPS, Budget, Refused


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("name", "method", "url"),
    [
        ("trades", "GET", "https://data-api.polymarket.com/v2/trades"),
        ("gamma", "GET", "https://gamma-api.polymarket.com/markets"),
        ("clob", "GET", "https://clob.polymarket.com/simplified-markets"),
        ("polygon", "POST", "https://polygon-rpc.com/"),
    ],
)
async def test_attempt_cap_includes_failed_responses_and_stays_closed(
    tmp_path: Path, name: str, method: str, url: str
) -> None:
    # Arrange / Act
    seen: list[int] = []

    async def app(
        _scope: MutableMapping[str, Any],
        _receive: Callable[[], Awaitable[MutableMapping[str, Any]]],
        send: Callable[[MutableMapping[str, Any]], Awaitable[None]],
    ) -> None:
        seen.append(1)
        await send({"type": "http.response.start", "status": 503, "headers": []})
        await send({"type": "http.response.body", "body": b"retry"})

    guard = GuardedTransport(
        Budget(),
        Evidence(tmp_path / "e"),
        "https://polygon-rpc.com/",
        _test_transport=httpx.ASGITransport(app=app),
    )
    async with httpx.AsyncClient(transport=guard) as client:
        for _ in range(CAPS[name]):
            await client.request(
                method, url, json={"jsonrpc": "2.0", "method": "test", "params": []}
            )
        for _ in range(2):
            with pytest.raises(Refused):
                await client.request(
                    method, url, json={"jsonrpc": "2.0", "method": "test", "params": []}
                )

    # Assert
    assert len(seen) == CAPS[name]
