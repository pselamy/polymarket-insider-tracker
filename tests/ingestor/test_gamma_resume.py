"""Gamma refresh checkpoints exercised with offline HTTP and Redis boundaries."""

import asyncio
from collections.abc import Awaitable, Callable

import httpx
import pytest
from fakeredis import FakeAsyncRedis
from redis.typing import EncodableT, ExpiryT, KeyT

from polymarket_insider_tracker.ingestor.gamma_client import GammaClient
from polymarket_insider_tracker.ingestor.gamma_volume_refresh import GammaVolumeRefresh
from polymarket_insider_tracker.ingestor.volume_store import (
    CURSOR_KEY,
    DEFAULT_VOLUME_KEY_PREFIX,
    VolumeStore,
)
from tests.ingestor.test_volume_store import MARKET_METADATA

CURSOR = "next+/=&"


def _page(condition_id: str, next_cursor: str | None = None) -> httpx.Response:
    payload: dict[str, object] = {"markets": [{"conditionId": condition_id, "volume24hr": 5}]}
    if next_cursor is not None:
        payload["next_cursor"] = next_cursor
    return httpx.Response(200, json=payload)


def _keyset_transport(
    handler: Callable[[httpx.Request], Awaitable[httpx.Response]],
) -> httpx.MockTransport:
    async def respond(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/markets":
            return httpx.Response(200, json=[])
        return await handler(request)

    return httpx.MockTransport(respond)


async def test_stop_saves_completed_pages_and_a_new_refresher_resumes(
    fake_redis: FakeAsyncRedis,
) -> None:
    # Arrange
    blocked = asyncio.Event()
    cursors: list[str | None] = []

    async def handler(request: httpx.Request) -> httpx.Response:
        cursor = request.url.params.get("after_cursor")
        cursors.append(cursor)
        if cursor is None:
            return _page("first", CURSOR)
        if not blocked.is_set():
            blocked.set()
            await asyncio.Event().wait()
        return _page("second")

    store = VolumeStore(fake_redis)
    async with httpx.AsyncClient(
        base_url="https://test.invalid", transport=_keyset_transport(handler)
    ) as http:
        running = GammaVolumeRefresh(
            GammaClient(http_client=http, page_limit=1), store, interval_seconds=0
        )

        # Act
        running.start()
        try:
            await asyncio.wait_for(blocked.wait(), timeout=5)
            before_stop = await store.read("first")
        finally:
            await running.stop()
        restarted = GammaVolumeRefresh(GammaClient(http_client=http, page_limit=1), store)
        await restarted.refresh_once()
        saved = await store.read_cursor()
        after_restart = await store.read("second")

    # Assert
    assert (cursors, before_stop is not None, after_restart is not None, saved) == (
        [None, CURSOR, CURSOR],
        True,
        True,
        None,
    )


@pytest.mark.parametrize("budget", [1, 2], ids=["budget", "transient"])
async def test_resume_after_a_cut_short_refresh(fake_redis: FakeAsyncRedis, budget: int) -> None:
    # Arrange
    recovered = asyncio.Event()
    requests: list[str | None] = []

    async def handler(request: httpx.Request) -> httpx.Response:
        cursor = request.url.params.get("after_cursor")
        requests.append(cursor)
        if cursor is None:
            return _page("first", CURSOR)
        if not recovered.is_set():
            return httpx.Response(503)
        return _page("second")

    store = VolumeStore(fake_redis)
    expected = [None, *([CURSOR] * budget)]
    async with httpx.AsyncClient(
        base_url="https://test.invalid", transport=_keyset_transport(handler)
    ) as http:
        gamma = GammaClient(http_client=http, page_limit=1, max_pages=budget, max_retries=1)
        refresh = GammaVolumeRefresh(gamma, store)

        # Act
        await refresh.refresh_once()
        partial = (await store.merge(MARKET_METADATA)).volume_unavailable_reason
        recovered.set()
        await refresh.refresh_once()
        complete = (await store.merge(MARKET_METADATA)).volume_unavailable_reason

    # Assert
    assert (requests, partial, complete) == (
        expected,
        "crawl_truncated",
        "absent_from_complete_crawl",
    )


@pytest.mark.parametrize("status", [422, 200], ids=["rejected", "repeated"])
async def test_unusable_cursor_restarts_at_the_head_next_refresh(
    fake_redis: FakeAsyncRedis, status: int
) -> None:
    # Arrange
    store = VolumeStore(fake_redis)
    await store.write_page({}, CURSOR)
    requests: list[str | None] = []

    async def handler(request: httpx.Request) -> httpx.Response:
        cursor = request.url.params.get("after_cursor")
        requests.append(cursor)
        if cursor is None:
            return _page("fresh")
        return httpx.Response(422) if status == 422 else _page("loop", CURSOR)

    async with httpx.AsyncClient(
        base_url="https://test.invalid", transport=_keyset_transport(handler)
    ) as http:
        refresh = GammaVolumeRefresh(GammaClient(http_client=http, page_limit=1), store)

        # Act
        await refresh.refresh_once()
        await refresh.refresh_once()

    # Assert
    assert requests == [CURSOR, None]


@pytest.mark.parametrize("fail_on", ["second", CURSOR_KEY], ids=["volume", "cursor"])
async def test_volume_write_failure_does_not_checkpoint_the_page(
    fake_redis: FakeAsyncRedis, monkeypatch: pytest.MonkeyPatch, fail_on: str
) -> None:
    # Arrange
    store = VolumeStore(fake_redis)
    await store.write_page({}, CURSOR)
    write = fake_redis.setex

    async def write_except_for_failure(name: KeyT, time: ExpiryT, value: EncodableT) -> bool:
        if name == DEFAULT_VOLUME_KEY_PREFIX + fail_on:
            raise ConnectionError("simulated write failure")
        return bool(await write(name, time, value))

    monkeypatch.setattr(fake_redis, "setex", write_except_for_failure)

    async def handler(_: httpx.Request) -> httpx.Response:
        return _page("second", "next-after-second")

    transport = _keyset_transport(handler)
    async with httpx.AsyncClient(base_url="https://test.invalid", transport=transport) as http:
        refresh = GammaVolumeRefresh(
            GammaClient(http_client=http, page_limit=1, max_pages=1), store
        )

        # Act
        await refresh.refresh_once()
        saved = await store.read_cursor()

    # Assert
    assert saved == CURSOR


@pytest.mark.parametrize("decoded", [False, True], ids=["bytes", "text"])
async def test_checkpoint_round_trips_with_either_redis_response_mode(decoded: bool) -> None:
    # Arrange
    async with FakeAsyncRedis(decode_responses=decoded) as redis:
        store = VolumeStore(redis)
        await store.write_page({}, CURSOR)

        # Act
        saved = await store.read_cursor()

    # Assert
    assert saved == CURSOR
