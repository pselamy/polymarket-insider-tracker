"""Offline regressions proving service journeys never touch the configured Redis database (#472)."""

from __future__ import annotations

import uuid
from contextlib import AbstractContextManager, nullcontext
from urllib.parse import parse_qs, urlsplit

import pytest
from fakeredis import FakeAsyncRedis, FakeServer
from hypothesis import given
from hypothesis import strategies as st
from sqlalchemy.ext.asyncio import AsyncEngine
from tests.fakes.redis_await import key_count, read_hash, read_list, scored_members
from tests.integration import test_v2_default_journey_services as service_journeys
from tests.integration.test_v2_default_journey_services import DEFAULT_COVERAGE
from tests.stories import _backends as story_backends

from polymarket_insider_tracker.endpoints import OFFICIAL_V2_TRADES_URL
from polymarket_insider_tracker.ingestor.models import MarketMetadata, TradeEvent
from polymarket_insider_tracker.ingestor.observation_boundary import (
    BoundaryOrigin,
    LossEvent,
    LossReason,
    ObservationBoundary,
)
from polymarket_insider_tracker.storage.database import DatabaseManager

BASE_REDIS_URL = "redis://localhost:6379/0"


def _db_index_from_url(url: str) -> int:
    parsed = urlsplit(url)
    query_db = parse_qs(parsed.query).get("db")
    if query_db:
        return int(query_db[0])
    segment = parsed.path.strip("/")
    return int(segment) if segment else 0


class _MultiDbFakeRedisFactory:
    """Routes ``from_url`` onto a shared in-memory ``FakeServer`` by Redis database number."""

    def __init__(self, server: FakeServer) -> None:
        self.server = server
        self.opened_dbs: list[int] = []

    def from_url(self, url: str) -> FakeAsyncRedis:
        db = _db_index_from_url(url)
        self.opened_dbs.append(db)
        return FakeAsyncRedis(server=self.server, db=db)


async def _seed_tracker_boundary(redis: FakeAsyncRedis) -> tuple[str, str, str]:
    boundary = ObservationBoundary(
        redis,
        trades_url=OFFICIAL_V2_TRADES_URL,
        coverage=DEFAULT_COVERAGE,
        horizon_seconds=600,
        clock=lambda: 1_788_983_000.0,
    )
    loss = LossEvent(
        from_time=1_788_982_000,
        to_time=1_788_982_500,
        reason=LossReason.HORIZON_EXPIRED,
        detected_at=1_788_982_505,
        recorded_at=1_788_982_900,
        pages_examined=2,
    )
    await boundary.advance(
        boundary_time=1_788_982_990,
        origin=BoundaryOrigin.PROVEN,
        last_request_end=1_788_983_000,
        identities={"tx-existing:0x01": 1_788_982_990},
        loss_events=(loss,),
    )
    return (boundary.checkpoint_key, boundary.identities_key, boundary.loss_events_key)


async def _snapshot_boundary(
    redis: FakeAsyncRedis, keys: tuple[str, str, str]
) -> tuple[dict[bytes, bytes], list[tuple[bytes, float]], list[bytes]]:
    checkpoint = await read_hash(redis, keys[0])
    identities = await scored_members(redis, keys[1])
    losses = await read_list(redis, keys[2])
    return checkpoint, identities, losses


@pytest.mark.asyncio
async def test_services_restart_journey_preserves_existing_tracker_checkpoint(
    unused_tcp_port: int,
    db_manager: DatabaseManager,
    async_engine: AsyncEngine,
    sample_trade_event: TradeEvent,
    niche_market: MarketMetadata,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Arrange
    server = FakeServer()
    tracker_redis = FakeAsyncRedis(server=server, db=0)
    factory = _MultiDbFakeRedisFactory(server)
    monkeypatch.setenv("REDIS_URL", BASE_REDIS_URL)
    monkeypatch.setattr(service_journeys, "redis_factory", lambda: factory)

    try:
        boundary_keys = await _seed_tracker_boundary(tracker_redis)
        await tracker_redis.set("tracker:unrelated", "keep-me")
        before = await _snapshot_boundary(tracker_redis, boundary_keys)

        # Act
        await service_journeys.test_v2_default_restart_resumes_the_boundary_and_deduplicates_replay(
            unused_tcp_port=unused_tcp_port,
            db_manager=db_manager,
            async_engine=async_engine,
            sample_trade_event=sample_trade_event,
            niche_market=niche_market,
            monkeypatch=monkeypatch,
        )
        after = await _snapshot_boundary(tracker_redis, boundary_keys)
        unrelated = await tracker_redis.get("tracker:unrelated")
        disposable_counts = [
            await key_count(FakeAsyncRedis(server=server, db=db))
            for db in set(factory.opened_dbs)
            if db != 0
        ]
    finally:
        await tracker_redis.aclose()

    # Assert
    assert (after, unrelated, disposable_counts) == (before, b"keep-me", [0])


@pytest.mark.asyncio
async def test_services_disposable_redis_preserves_concurrent_keys_and_cleans_on_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Arrange
    server = FakeServer()
    tracker_redis = FakeAsyncRedis(server=server, db=0)
    factory = _MultiDbFakeRedisFactory(server)
    monkeypatch.setattr(service_journeys, "redis_factory", lambda: factory)

    try:
        await tracker_redis.set("tracker:existing", "v1")
        # Act
        with pytest.raises(RuntimeError, match="injected journey failure"):
            async with service_journeys.disposable_redis_database(BASE_REDIS_URL) as isolated:
                await isolated.set("journey:temp", "ephemeral")
                await tracker_redis.set("tracker:concurrent", "written-during-test")
                raise RuntimeError("injected journey failure")

        configured_values = (
            await tracker_redis.get("tracker:existing"),
            await tracker_redis.get("tracker:concurrent"),
        )
        disposable_counts = [
            await key_count(FakeAsyncRedis(server=server, db=db))
            for db in set(factory.opened_dbs)
            if db != 0
        ]
    finally:
        await tracker_redis.aclose()

    # Assert
    assert (configured_values, disposable_counts) == ((b"v1", b"written-during-test"), [0])


@pytest.mark.asyncio
async def test_services_disposable_redis_fails_closed_when_no_alternate_db_is_empty(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Arrange
    server = FakeServer()
    clients = [FakeAsyncRedis(server=server, db=db) for db in range(16)]
    factory = _MultiDbFakeRedisFactory(server)
    monkeypatch.setattr(service_journeys, "redis_factory", lambda: factory)

    try:
        for index, client in enumerate(clients):
            await client.set(f"occupied:{index}", "keep")

        # Act
        with pytest.raises(RuntimeError, match="no empty disposable Redis database"):
            async with service_journeys.disposable_redis_database(BASE_REDIS_URL):
                pass
        configured = await clients[0].get("occupied:0")
    finally:
        for client in clients:
            await client.aclose()

    # Assert
    assert configured == b"keep"


@given(st.integers(min_value=0, max_value=15), st.booleans())
async def test_disposable_redis_selects_distinct_empty_db_for_any_configured_db(
    configured_db: int, use_query_param: bool
) -> None:
    # Arrange
    server = FakeServer()
    configured_client = FakeAsyncRedis(server=server, db=configured_db)
    factory = _MultiDbFakeRedisFactory(server)
    url = (
        f"redis://localhost:6379?db={configured_db}"
        if use_query_param
        else f"redis://localhost:6379/{configured_db}"
    )
    marker = f"existing:{uuid.uuid4().hex}"
    await configured_client.set(marker, "intact")

    # Act
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(service_journeys, "redis_factory", lambda: factory)
        async with service_journeys.disposable_redis_database(url) as isolated:
            await isolated.set("disposable:key", "temp")
            used_dbs = set(factory.opened_dbs)
    survived = await configured_client.get(marker)
    await configured_client.aclose()

    # Assert
    assert (configured_db not in used_dbs, survived) == (True, b"intact")


def _no_postgres(_monkeypatch: pytest.MonkeyPatch) -> AbstractContextManager[str]:
    return nullcontext("unused")


@pytest.fixture
def story_redis(monkeypatch: pytest.MonkeyPatch) -> FakeAsyncRedis:
    """The story gate's Redis database, with the gate's PostgreSQL step replaced."""
    server = FakeServer()
    monkeypatch.setenv("REDIS_URL", BASE_REDIS_URL)
    monkeypatch.setenv("DATABASE_URL", "postgresql+psycopg://tracker:unused@127.0.0.1:1/stories")
    monkeypatch.setattr(story_backends, "redis_factory", lambda: _MultiDbFakeRedisFactory(server))
    monkeypatch.setattr(story_backends, "disposable_database", _no_postgres)
    return FakeAsyncRedis(server=server, db=story_backends.STORY_REDIS_DB)


async def test_service_stories_refuse_a_story_database_that_holds_keys(
    story_redis: FakeAsyncRedis, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Arrange
    await story_redis.set("tracker:existing", "keep-me")

    # Act
    with pytest.raises(pytest.fail.Exception, match="database 13 is not empty"):
        async with story_backends.service_backends(monkeypatch):
            pass
    survived = await story_redis.get("tracker:existing")

    # Assert
    assert survived == b"keep-me"


async def test_service_stories_leave_their_empty_database_empty(
    story_redis: FakeAsyncRedis, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Arrange
    story_key = "story:temp"

    # Act
    async with story_backends.service_backends(monkeypatch):
        await story_redis.set(story_key, "ephemeral")
    remaining = await key_count(story_redis)

    # Assert
    assert remaining == 0
