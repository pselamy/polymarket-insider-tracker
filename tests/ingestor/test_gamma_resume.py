"""Gamma refresh checkpoints exercised with offline HTTP and Redis boundaries."""

import asyncio
import logging
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta

import httpx
import pytest
from fakeredis import FakeAsyncRedis
from hypothesis import given
from hypothesis import strategies as st
from redis.typing import EncodableT, ExpiryT, KeyT

from polymarket_insider_tracker.ingestor.gamma_client import GammaClient
from polymarket_insider_tracker.ingestor.gamma_volume_refresh import GammaVolumeRefresh
from polymarket_insider_tracker.ingestor.volume_store import (
    CURSOR_KEY,
    DEFAULT_VOLUME_KEY_PREFIX,
    PASS_STATE_KEY,
    VOLUME_RECORD_TTL_SECONDS,
    VolumeStore,
)
from tests.ingestor.test_gamma_volume_refresh import ManualClock
from tests.ingestor.test_volume_store import MARKET_METADATA

CURSOR = "next+/=&"
SECRET_CURSOR = "opaque-cursor-token-98765"
PASS_START = datetime(2026, 12, 31, tzinfo=UTC)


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


def _cursor_leaked(text: str | None, caplog: pytest.LogCaptureFixture) -> bool:
    return SECRET_CURSOR in (text or "") or any(
        SECRET_CURSOR in record.getMessage() for record in caplog.records
    )


async def _expire_record(redis: FakeAsyncRedis, condition_id: str, expired: bool) -> None:
    if expired:
        await redis.delete(DEFAULT_VOLUME_KEY_PREFIX + condition_id)


@pytest.mark.parametrize(
    ("first_page_cid", "segment_gap_seconds", "post_lookup_advance", "expected_reason"),
    [
        ("other-market", 300, 0, "absent_from_complete_crawl"),
        (MARKET_METADATA.condition_id, VOLUME_RECORD_TTL_SECONDS + 10, 0, "no_volume_record"),
        (MARKET_METADATA.condition_id, 900, 350, "no_volume_record"),
    ],
    ids=["within-ttl", "pass-exceeds-ttl", "expired-after-pass"],
)
async def test_long_pass_expiry_never_reports_confirmed_absent(
    fake_redis: FakeAsyncRedis,
    first_page_cid: str,
    segment_gap_seconds: int,
    post_lookup_advance: int,
    expected_reason: str,
) -> None:
    # Arrange
    clock = ManualClock(PASS_START)

    async def handler(request: httpx.Request) -> httpx.Response:
        if request.url.params.get("after_cursor") is None:
            return _page(first_page_cid, CURSOR)
        return _page("tail-market")

    store = VolumeStore(fake_redis, clock=clock.now)
    async with httpx.AsyncClient(
        base_url="https://test.invalid", transport=_keyset_transport(handler)
    ) as http:
        gamma = GammaClient(http_client=http, page_limit=1, max_pages=1, clock=clock.now)
        refresh = GammaVolumeRefresh(gamma, store, clock=clock.now)

        # Act
        await refresh.refresh_once()
        clock.advance(segment_gap_seconds)
        await _expire_record(
            fake_redis, first_page_cid, segment_gap_seconds >= VOLUME_RECORD_TTL_SECONDS
        )
        await refresh.refresh_once()
        clock.advance(post_lookup_advance)
        await _expire_record(fake_redis, first_page_cid, post_lookup_advance > 0)
        merged = await store.merge(MARKET_METADATA)

    # Assert
    assert merged.volume_unavailable_reason == expected_reason


async def test_cross_segment_repeated_cursor_clears_checkpoint_and_restarts(
    fake_redis: FakeAsyncRedis, caplog: pytest.LogCaptureFixture
) -> None:
    # Arrange
    requests: list[str | None] = []
    loop_active = True
    loop_pages: dict[str | None, httpx.Response] = {
        None: _page("p1", SECRET_CURSOR),
        SECRET_CURSOR: _page("p2", "cursor-2"),
        "cursor-2": _page("p3", SECRET_CURSOR),
    }

    async def handler(request: httpx.Request) -> httpx.Response:
        cursor = request.url.params.get("after_cursor")
        requests.append(cursor)
        return loop_pages[cursor] if loop_active else _page("recovered")

    store = VolumeStore(fake_redis)
    async with httpx.AsyncClient(
        base_url="https://test.invalid", transport=_keyset_transport(handler)
    ) as http:
        gamma = GammaClient(http_client=http, page_limit=1, max_pages=2)
        refresh = GammaVolumeRefresh(gamma, store)

        # Act
        with caplog.at_level(logging.WARNING):
            await refresh.refresh_once()
            await refresh.refresh_once()
            saved_after_loop = await store.read_cursor()
            loop_active = False
            await refresh.refresh_once()

    # Assert
    assert (requests, saved_after_loop, _cursor_leaked(refresh.last_error, caplog)) == (
        [None, SECRET_CURSOR, "cursor-2", None],
        None,
        False,
    )


def _stall_handler(
    requests: list[str | None],
    response_factory: Callable[[], httpx.Response],
    should_fail: Callable[[], bool],
) -> Callable[[httpx.Request], Awaitable[httpx.Response]]:
    async def handler(request: httpx.Request) -> httpx.Response:
        cursor = request.url.params.get("after_cursor")
        requests.append(cursor)
        if cursor is None:
            return _page("head", SECRET_CURSOR)
        return response_factory() if should_fail() else _page("tail")

    return handler


@pytest.mark.parametrize(
    "response_factory",
    [
        lambda: httpx.Response(422),
        lambda: httpx.Response(400),
        lambda: httpx.Response(200, json={"markets": [], "next_cursor": None}),
        lambda: httpx.Response(200, json={"markets": [], "next_cursor": ""}),
    ],
    ids=["http-422", "http-400", "null-cursor", "empty-cursor"],
)
async def test_unexpected_cursor_response_restarts_and_surfaces_recurring_stall(
    fake_redis: FakeAsyncRedis,
    caplog: pytest.LogCaptureFixture,
    response_factory: Callable[[], httpx.Response],
) -> None:
    # Arrange
    fail_resumed = True
    requests: list[str | None] = []
    handler = _stall_handler(requests, response_factory, lambda: fail_resumed)

    store = VolumeStore(fake_redis)
    async with httpx.AsyncClient(
        base_url="https://test.invalid", transport=_keyset_transport(handler)
    ) as http:
        gamma = GammaClient(http_client=http, page_limit=1, max_pages=1, max_retries=1)
        refresh = GammaVolumeRefresh(gamma, store)

        # Act
        with caplog.at_level(logging.WARNING):
            for _ in range(4):
                await refresh.refresh_once()
            stalled_error = refresh.last_error
            saved_after_stall = await store.read_cursor()
            fail_resumed = False
            await refresh.refresh_once()
            await refresh.refresh_once()
            recovered_error = refresh.last_error

    # Assert
    assert (
        requests,
        saved_after_stall,
        stalled_error is not None,
        recovered_error,
        _cursor_leaked(stalled_error, caplog),
    ) == (
        [None, SECRET_CURSOR, None, SECRET_CURSOR, None, SECRET_CURSOR],
        None,
        True,
        None,
        False,
    )


@pytest.mark.parametrize(
    "bad_response",
    [
        lambda: httpx.Response(422),
        lambda: httpx.Response(200, json={"markets": [], "next_cursor": None}),
        lambda: _page("loop", "cursor-1"),
    ],
    ids=["http-422", "null-cursor", "cross-segment-loop"],
)
async def test_recurring_cursor_reset_in_third_segment_surfaces_until_pass_completes(
    fake_redis: FakeAsyncRedis,
    caplog: pytest.LogCaptureFixture,
    bad_response: Callable[[], httpx.Response],
) -> None:
    # Arrange
    fail_third = True
    pages: dict[str | None, Callable[[], httpx.Response]] = {
        None: lambda: _page("seg-1", "cursor-1"),
        "cursor-1": lambda: _page("seg-2", SECRET_CURSOR),
        SECRET_CURSOR: lambda: bad_response() if fail_third else _page("seg-3"),
    }

    async def handler(request: httpx.Request) -> httpx.Response:
        return pages[request.url.params.get("after_cursor")]()

    store = VolumeStore(fake_redis)
    async with httpx.AsyncClient(
        base_url="https://test.invalid", transport=_keyset_transport(handler)
    ) as http:
        gamma = GammaClient(http_client=http, page_limit=1, max_pages=1, max_retries=1)
        refresh = GammaVolumeRefresh(gamma, store)

        # Act
        with caplog.at_level(logging.WARNING):
            for _ in range(6):
                await refresh.refresh_once()
            stalled_error = refresh.last_error
            fail_third = False
            await refresh.refresh_once()
            await refresh.refresh_once()
            mid_pass_error = refresh.last_error
            await refresh.refresh_once()
            recovered_error = refresh.last_error

    # Assert
    assert (
        stalled_error is not None,
        mid_pass_error == stalled_error,
        recovered_error,
        _cursor_leaked(stalled_error, caplog),
    ) == (True, True, None, False)


@given(st.sampled_from([b"", b"\xff", b"\x80\x81", b"\xc3\x28", b"ok\xfe"]))
async def test_malformed_utf8_cursor_bytes_are_cleared_and_restarted(bad_bytes: bytes) -> None:
    # Arrange
    requests: list[str | None] = []

    async def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request.url.params.get("after_cursor"))
        return _page("fresh")

    async with FakeAsyncRedis() as redis:
        await redis.set(DEFAULT_VOLUME_KEY_PREFIX + CURSOR_KEY, bad_bytes)
        store = VolumeStore(redis)
        async with httpx.AsyncClient(
            base_url="https://test.invalid", transport=_keyset_transport(handler)
        ) as http:
            refresh = GammaVolumeRefresh(GammaClient(http_client=http, page_limit=1), store)

            # Act
            await refresh.refresh_once()
            saved = await store.read_cursor()
            fresh = await store.read("fresh")

    # Assert
    assert (requests, saved, fresh is not None) == ([None], None, True)


async def test_empty_text_cursor_checkpoint_is_cleared_and_restarted() -> None:
    # Arrange
    requests: list[str | None] = []

    async def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request.url.params.get("after_cursor"))
        return _page("fresh")

    async with FakeAsyncRedis(decode_responses=True) as redis:
        await redis.set(DEFAULT_VOLUME_KEY_PREFIX + CURSOR_KEY, "")
        store = VolumeStore(redis)
        async with httpx.AsyncClient(
            base_url="https://test.invalid", transport=_keyset_transport(handler)
        ) as http:
            refresh = GammaVolumeRefresh(GammaClient(http_client=http, page_limit=1), store)

            # Act
            await refresh.refresh_once()
            saved = await store.read_cursor()

    # Assert
    assert (requests, saved) == ([None], None)


@pytest.mark.parametrize(
    "raw_pass_state",
    [
        None,
        '{"started_at": "not-a-timestamp", "seen_hashes": "not-a-list"}',
        '{"started_at": 123, "seen_hashes": [1, "ok"]}',
    ],
    ids=["missing", "invalid-timestamp-and-hashes", "non-string-timestamp"],
)
async def test_corrupted_or_missing_pass_state_never_reports_confirmed_absent(
    fake_redis: FakeAsyncRedis, raw_pass_state: str | None
) -> None:
    # Arrange
    clock = ManualClock(PASS_START)
    await fake_redis.set(DEFAULT_VOLUME_KEY_PREFIX + CURSOR_KEY, CURSOR)
    if raw_pass_state is not None:
        await fake_redis.set(DEFAULT_VOLUME_KEY_PREFIX + PASS_STATE_KEY, raw_pass_state)

    async def handler(_request: httpx.Request) -> httpx.Response:
        return _page("tail-market")

    store = VolumeStore(fake_redis, clock=clock.now)
    async with httpx.AsyncClient(
        base_url="https://test.invalid", transport=_keyset_transport(handler)
    ) as http:
        gamma = GammaClient(http_client=http, page_limit=1, max_pages=1, clock=clock.now)
        refresh = GammaVolumeRefresh(gamma, store, clock=clock.now)

        # Act
        await refresh.refresh_once()
        merged = await store.merge(MARKET_METADATA)

    # Assert
    assert merged.volume_unavailable_reason == "no_volume_record"


def _ranked_outage_and_keyset_422(request: httpx.Request) -> httpx.Response:
    if request.url.path == "/markets":
        return httpx.Response(503)
    if request.url.params.get("after_cursor") is None:
        return _page("head", SECRET_CURSOR)
    return httpx.Response(422)


async def test_ranked_outage_and_keyset_stall_combine_in_last_error(
    fake_redis: FakeAsyncRedis, caplog: pytest.LogCaptureFixture
) -> None:
    # Arrange
    store = VolumeStore(fake_redis)
    async with httpx.AsyncClient(
        base_url="https://test.invalid",
        transport=httpx.MockTransport(_ranked_outage_and_keyset_422),
    ) as http:
        gamma = GammaClient(
            http_client=http,
            page_limit=1,
            max_pages=1,
            max_retries=1,
            retry_base_delay_seconds=0,
        )
        refresh = GammaVolumeRefresh(gamma, store)

        # Act
        with caplog.at_level(logging.WARNING):
            for _ in range(4):
                await refresh.refresh_once()
            error = refresh.last_error or ""

    # Assert
    assert (
        "gamma ranked refresh failed:" in error,
        "gamma keyset pagination stalled" in error,
        _cursor_leaked(error, caplog),
    ) == (True, True, False)


async def test_documented_omitted_cursor_differs_from_unexpected_null_cursor(
    fake_redis: FakeAsyncRedis,
) -> None:
    # Arrange
    store = VolumeStore(fake_redis)
    await store.write_page({}, SECRET_CURSOR)
    clock = ManualClock(PASS_START + timedelta(seconds=1))

    async def null_handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"markets": [], "next_cursor": None})

    async def omitted_handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"markets": []})

    # Act
    async with httpx.AsyncClient(
        base_url="https://test.invalid", transport=_keyset_transport(null_handler)
    ) as http:
        null_crawl = await GammaClient(http_client=http, clock=clock.now).crawl_active_markets(
            after_cursor=SECRET_CURSOR
        )
    async with httpx.AsyncClient(
        base_url="https://test.invalid", transport=_keyset_transport(omitted_handler)
    ) as http:
        omitted_crawl = await GammaClient(http_client=http, clock=clock.now).crawl_active_markets(
            after_cursor=SECRET_CURSOR
        )

    # Assert
    assert (
        (null_crawl.truncated, null_crawl.restart_required),
        (omitted_crawl.truncated, omitted_crawl.restart_required),
    ) == ((True, True), (False, False))
