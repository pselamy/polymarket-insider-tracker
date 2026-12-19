"""Polygon JSON-RPC provider with no hidden retries or redirects."""

from __future__ import annotations

from typing import Any

import httpx
from web3.providers.async_base import AsyncBaseProvider
from web3.types import RPCEndpoint, RPCResponse


class GuardedPolygonProvider(AsyncBaseProvider):
    """Send each JSON-RPC call exactly once through the supplied guarded client."""

    global_ccip_read_enabled = False

    def __init__(self, client: httpx.AsyncClient, url: str) -> None:
        super().__init__()
        self._client = client
        self._url = url
        self._next_id = 0

    async def make_request(self, method: RPCEndpoint, params: Any) -> RPCResponse:
        self._next_id += 1
        response = await self._client.post(
            self._url,
            json={"jsonrpc": "2.0", "id": self._next_id, "method": method, "params": params},
            follow_redirects=False,
        )
        response.raise_for_status()
        result: RPCResponse = response.json()
        return result

    async def make_batch_request(
        self, requests: list[tuple[RPCEndpoint, Any]]
    ) -> list[RPCResponse] | RPCResponse:
        raise NotImplementedError("batch requests are refused")
