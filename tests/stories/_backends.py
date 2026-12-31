"""Story storage backends: hermetic (SQLite + fakeredis) or fail-closed real PostgreSQL + Redis.

``RUN_SERVICE_TESTS=1`` selects the ``services`` configuration. In that configuration a missing or
unreachable ``DATABASE_URL``/``REDIS_URL`` fails the story with an error; it never skips and never
falls back to SQLite or ``fakeredis``. Without it, the ``hermetic`` configuration uses a
file-backed SQLite engine with the product schema and a private ``fakeredis`` server.
"""

from __future__ import annotations

import os
from collections.abc import AsyncGenerator, Awaitable, Generator
from contextlib import asynccontextmanager, contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Literal, Protocol
from urllib.parse import urlsplit, urlunsplit

import pytest
from fakeredis import FakeAsyncRedis, FakeServer
from redis.asyncio import Redis
from scripts._service_safety import validate_loopback_redis_url
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine
from tests.fakes.redis_await import key_count, ping_ok, redis_factory, settled
from tests.integration.test_postgres_journey import disposable_database

from polymarket_insider_tracker.storage.database import DatabaseManager
from polymarket_insider_tracker.storage.models import Base

StoryConfig = Literal["hermetic", "services"]
SERVICE_SWITCH = "RUN_SERVICE_TESTS"
# A dedicated logical database keeps story keys apart from the other service gates' keys.
STORY_REDIS_DB = 13
_UNUSED_POSTGRES_URL = "postgresql+psycopg://tracker:unused@127.0.0.1:1/stories"


def story_config() -> StoryConfig:
    """The configuration this process runs stories in."""
    return "services" if os.environ.get(SERVICE_SWITCH) == "1" else "hermetic"


def required_service_url(name: str) -> str:
    """The configured service URL; a missing one fails closed instead of skipping."""
    value = os.environ.get(name, "").strip()
    if not value:
        pytest.fail(f"{SERVICE_SWITCH}=1 requires {name}; refusing to downgrade to a fake")
    return value


def story_redis_url(base_url: str) -> str:
    """``base_url`` (loopback only) pointed at the dedicated story logical database."""
    parts = urlsplit(validate_loopback_redis_url(base_url))
    return urlunsplit((parts.scheme, parts.netloc, f"/{STORY_REDIS_DB}", parts.query, ""))


@dataclass
class StoryBackends:
    """Where a story's pipeline keeps durable state, and how a test observes it."""

    config: StoryConfig
    database_url: str
    redis_url: str
    sqlite_path: Path | None
    fake_server: FakeServer | None

    def redis_client(self) -> Redis:
        """A new client on the story's Redis (each owner closes its own)."""
        if self.fake_server is not None:
            return FakeAsyncRedis(server=self.fake_server)
        return redis_factory().from_url(self.redis_url)

    def engine(self) -> AsyncEngine:
        """A new engine on the story's database."""
        if self.sqlite_path is not None:
            return create_async_engine(f"sqlite+aiosqlite:///{self.sqlite_path}")
        return create_async_engine(self.database_url)

    def database_manager(self, url: str) -> DatabaseManager:
        """The production manager for ``url``; hermetic stories attach the SQLite engine."""
        manager = DatabaseManager(url, async_mode=True)
        if self.sqlite_path is not None:
            manager.attach_async_engine(self.engine())
        return manager


async def create_sqlite_schema(path: Path) -> None:
    engine = create_async_engine(f"sqlite+aiosqlite:///{path}")
    try:
        async with engine.begin() as connection:
            await connection.run_sync(Base.metadata.create_all)
    finally:
        await engine.dispose()


@asynccontextmanager
async def hermetic_backends(tmp_path: Path) -> AsyncGenerator[StoryBackends]:
    """SQLite with the product schema plus a private fakeredis server."""
    path = tmp_path / "story.db"
    await create_sqlite_schema(path)
    yield StoryBackends("hermetic", _UNUSED_POSTGRES_URL, "redis://fake", path, FakeServer())


class _Flusher(Protocol):
    """The slice of ``redis.asyncio.Redis`` that clears the dedicated story database."""

    def flushdb(self) -> Awaitable[bool] | bool: ...


async def _flush(client: _Flusher) -> None:
    await settled(client.flushdb())


async def _require_empty_redis(url: str) -> None:
    """Fail before anything is written or deleted when the story database already holds keys."""
    client = redis_factory().from_url(url)
    try:
        if not await ping_ok(client):
            pytest.fail("the configured Redis did not answer PING")
        if await key_count(client) != 0:
            pytest.fail(
                f"Redis database {STORY_REDIS_DB} is not empty and the service stories would erase "
                "it; nothing was changed. Move or delete its keys, or use another Redis."
            )
    finally:
        await client.aclose()


async def _clear_redis(url: str) -> None:
    client = redis_factory().from_url(url)
    try:
        await _flush(client)
    finally:
        await client.aclose()


@contextmanager
def _migrated_database(monkeypatch: pytest.MonkeyPatch) -> Generator[str]:
    with disposable_database(monkeypatch) as url:
        yield url


@asynccontextmanager
async def service_backends(monkeypatch: pytest.MonkeyPatch) -> AsyncGenerator[StoryBackends]:
    """A disposable migrated PostgreSQL database and the dedicated loopback Redis database."""
    redis_url = story_redis_url(required_service_url("REDIS_URL"))
    required_service_url("DATABASE_URL")
    await _require_empty_redis(redis_url)
    with _migrated_database(monkeypatch) as database_url:
        try:
            yield StoryBackends("services", database_url, redis_url, None, None)
        finally:
            await _clear_redis(redis_url)
