"""Construct the guarded collaborators used by the smoke worker."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from pathlib import Path

import httpx
from scripts.e2e_smoke.clob import GuardedClob
from scripts.e2e_smoke.httpx_guard import Evidence, GuardedTransport
from scripts.e2e_smoke.policy import Budget
from scripts.e2e_smoke.polygon import GuardedPolygonProvider
from web3 import AsyncWeb3

from polymarket_insider_tracker.pipeline_components import ClientInjections


@dataclass
class GuardedClients:
    """The pipeline injections and their caller-owned HTTP connection pool."""

    client: httpx.AsyncClient
    injections: ClientInjections
    clob: GuardedClob

    async def close(self) -> None:
        """Close the guarded connection pool."""
        await self.client.aclose()


def guarded_clients(
    directory: Path, polygon_url: str, loop: asyncio.AbstractEventLoop
) -> GuardedClients:
    """Create all request paths without sending a request."""
    guard = GuardedTransport(Budget(), Evidence(directory), polygon_url)
    client = httpx.AsyncClient(
        base_url="https://gamma-api.polymarket.com", transport=guard, follow_redirects=False
    )
    clob = GuardedClob(client, loop)
    polygon = AsyncWeb3(GuardedPolygonProvider(client, polygon_url))
    injections = ClientInjections(trades=client, gamma=client, polygon=polygon, clob=clob)
    return GuardedClients(client, injections, clob)
