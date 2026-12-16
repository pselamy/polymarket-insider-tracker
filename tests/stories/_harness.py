"""``story_app``: the production pipeline assembly behind a real loopback HTTP server.

A story starts a real ``Pipeline`` with **no** installed components, so ``Pipeline.start`` runs the
production ``build_components(settings)`` over the boundaries of ``tests/stories/_boundaries.py``.
The health server binds ``port=0`` and the story reads the port the OS actually assigned; every
observation goes through a real ``aiohttp`` client over loopback TCP, recorded outbound requests,
persisted rows and Redis keys.
"""

from __future__ import annotations

import asyncio
import json
import time
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Any

import aiohttp
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import async_sessionmaker
from tests.fakes.redis_await import keys_matching, read_hash, read_list
from tests.stories._backends import StoryBackends
from tests.stories._boundaries import Boundaries

from polymarket_insider_tracker.config import DatabaseSettings, RedisSettings, Settings
from polymarket_insider_tracker.ingestor.health import ComponentStatus
from polymarket_insider_tracker.ingestor.metadata_sync import (
    DEFAULT_CACHE_TTL_SECONDS,
    DEFAULT_REDIS_KEY_PREFIX,
)
from polymarket_insider_tracker.ingestor.models import MarketMetadata
from polymarket_insider_tracker.pipeline import Pipeline
from polymarket_insider_tracker.storage.models import RiskAssessmentModel


def bind_settings(settings: Settings, backends: StoryBackends, port: int = 0) -> Settings:
    """``settings`` pointed at the story backends and (by default) an OS-assigned health port."""
    settings.database = DatabaseSettings.model_validate({"DATABASE_URL": backends.database_url})
    settings.redis = RedisSettings.model_validate({"REDIS_URL": backends.redis_url})
    settings.health_port = port
    return settings


async def cache_market(backends: StoryBackends, market: MarketMetadata) -> None:
    """Leave ``market`` in Redis the way a completed metadata sync does."""
    client = backends.redis_client()
    try:
        await client.setex(
            f"{DEFAULT_REDIS_KEY_PREFIX}{market.condition_id}",
            DEFAULT_CACHE_TTL_SECONDS,
            json.dumps(market.to_dict()),
        )
    finally:
        await client.aclose()


async def redis_keys(backends: StoryBackends, pattern: str) -> list[bytes]:
    """Every key on the story's Redis matching ``pattern``."""
    client = backends.redis_client()
    try:
        return sorted(await keys_matching(client, pattern))
    finally:
        await client.aclose()


async def redis_ttl(backends: StoryBackends, key: bytes) -> int:
    """The remaining time-to-live of ``key`` on the story's Redis, in seconds."""
    client = backends.redis_client()
    try:
        remaining: int = await client.ttl(key)
        return remaining
    finally:
        await client.aclose()


async def redis_hash(backends: StoryBackends, key: str) -> dict[bytes, bytes]:
    """The hash stored at ``key`` on the story's Redis."""
    client = backends.redis_client()
    try:
        return await read_hash(client, key)
    finally:
        await client.aclose()


async def redis_list(backends: StoryBackends, key: str) -> list[bytes]:
    """The list stored at ``key`` on the story's Redis, head first."""
    client = backends.redis_client()
    try:
        return await read_list(client, key)
    finally:
        await client.aclose()


async def assessment_rows(backends: StoryBackends) -> list[RiskAssessmentModel]:
    """Every stored assessment, read through a fresh engine independent of the pipeline's."""
    engine = backends.engine()
    try:
        async with async_sessionmaker(bind=engine, expire_on_commit=False)() as session:
            return list((await session.execute(select(RiskAssessmentModel))).scalars().all())
    finally:
        await engine.dispose()


DROPPABLE_TABLES = ("risk_assessments", "wallet_profiles", "funding_transfers")


async def drop_table(backends: StoryBackends, table: str) -> None:
    """Make every later write to ``table`` fail at the real database."""
    if table not in DROPPABLE_TABLES:
        raise ValueError(f"refusing to drop {table!r}")
    engine = backends.engine()
    try:
        async with engine.begin() as connection:
            await connection.execute(text(f"DROP TABLE {table}"))
    finally:
        await engine.dispose()


async def drop_assessment_table(backends: StoryBackends) -> None:
    """Make every later assessment insert fail at the real database."""
    await drop_table(backends, "risk_assessments")


@dataclass(frozen=True)
class HttpAnswer:
    """One HTTP answer as the caller sees it."""

    status: int
    content_type: str
    text: str

    def json(self) -> dict[str, Any]:
        loaded: dict[str, Any] = json.loads(self.text)
        return loaded


@dataclass
class StoryClient:
    """A real ``aiohttp`` client of the running health server."""

    session: aiohttp.ClientSession
    port: int

    async def get(self, path: str) -> HttpAnswer:
        async with self.session.get(f"http://127.0.0.1:{self.port}{path}") as response:
            return HttpAnswer(response.status, response.content_type, await response.text())

    async def live(self) -> HttpAnswer:
        return await self.get("/live")

    async def ready(self) -> HttpAnswer:
        return await self.get("/ready")

    async def health(self) -> HttpAnswer:
        return await self.get("/health")

    async def metrics(self) -> HttpAnswer:
        return await self.get("/metrics")


async def available_database() -> ComponentStatus:
    return ComponentStatus(status="up")


@dataclass
class StoryApp:
    """A started production pipeline, its boundaries, its backends and an HTTP client."""

    pipeline: Pipeline
    boundaries: Boundaries
    backends: StoryBackends
    client: StoryClient

    def use_available_database_checker(self) -> None:
        """Isolate a story from incidental database health-probe latency."""
        self.pipeline.health_monitor.set_component_checker("database", available_database)

    async def is_ready(self) -> bool:
        return (await self.client.ready()).status == 200

    async def held_between_cycles(self) -> bool:
        """Whether the paused poller has finished a cycle and waits at its next sleep."""
        return self.boundaries.pacer.waiting > 0

    async def next_cycle(self) -> None:
        """Release exactly one more acquisition cycle and wait until it is held again."""
        requests = self.boundaries.trade_requests
        self.boundaries.pacer.release()
        await wait_for(lambda: self._cycle_done(requests))

    async def _cycle_done(self, requests_before: int) -> bool:
        await asyncio.sleep(0)
        progressed = self.boundaries.trade_requests > requests_before
        return progressed and self.boundaries.pacer.waiting > 0


def bound_port(pipeline: Pipeline) -> int:
    """The port the OS assigned to the health server."""
    ports = {port for _, port in pipeline.health_monitor.http_addresses}
    assert len(ports) == 1, ports
    return ports.pop()


@asynccontextmanager
async def started_app(
    settings: Settings, boundaries: Boundaries, backends: StoryBackends
) -> AsyncGenerator[StoryApp]:
    """Start the production pipeline for the block; stop it and close the client afterwards."""
    pipeline = Pipeline(settings)
    boundaries.pacer.restart()
    await pipeline.start()
    try:
        async with aiohttp.ClientSession() as session:
            client = StoryClient(session, bound_port(pipeline))
            yield StoryApp(pipeline, boundaries, backends, client)
    finally:
        boundaries.pacer.let_go()
        await asyncio.wait_for(pipeline.stop(), 10.0)


async def wait_for(probe: Callable[[], Awaitable[bool]], *, timeout: float = 5.0) -> None:
    """Wait (bounded) for a story precondition before its Act step."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if await probe():
            return
        await asyncio.sleep(0.005)
    raise AssertionError("the story precondition was not reached in time")
