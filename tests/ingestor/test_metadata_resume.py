"""Offline evidence that the CLOB cache can be used and resumed after a partial listing."""

import asyncio
import contextlib
import threading

import pytest
from aiohttp import ClientSession
from fakeredis import FakeAsyncRedis
from hypothesis import given
from hypothesis import strategies as st
from redis.typing import EncodableT, ExpiryT, KeyT

from polymarket_insider_tracker.ingestor import clob_client
from polymarket_insider_tracker.ingestor.metadata_sync import (
    DEFAULT_REDIS_KEY_PREFIX,
    MarketMetadataSync,
    MetadataSyncError,
    SyncState,
)
from tests.fakes import FakeGammaClient
from tests.fakes.clob import TERMINAL_CURSOR, FakeBaseClobClient
from tests.fakes.pipeline import make_test_settings, wire_pipeline
from tests.fakes.web3 import FakeEth


def _client(sdk: FakeBaseClobClient) -> clob_client.ClobClient:
    def build(_host: str) -> FakeBaseClobClient:
        return sdk

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(clob_client, "BaseClobClient", build)
        return clob_client.ClobClient(max_retries=0, requests_per_second=10_000)


async def test_cached_page_is_readable_after_initial_listing_fails(
    fake_redis: FakeAsyncRedis,
) -> None:
    # Arrange: the next cursor has no recorded page, so the listing fails there.
    market = {"condition_id": "first", "tokens": [{"token_id": "t1", "outcome": "Yes"}]}
    sdk = FakeBaseClobClient([{"data": [market], "next_cursor": "next"}])
    sync = MarketMetadataSync(
        redis=fake_redis, clob_client=_client(sdk), gamma_client=FakeGammaClient()
    )

    # Act
    with contextlib.suppress(MetadataSyncError):
        await sync.start()
    try:
        cached = await sync.get_cached_market("first")
        outcomes = tuple(token.outcome for token in cached.tokens) if cached else ()
    finally:
        await sync.stop()

    # Assert
    assert outcomes == ("Yes",)


@given(st.integers(min_value=1, max_value=5))
async def test_restart_resumes_at_first_unfetched_page(prefix_length: int) -> None:
    # Arrange
    sdk = FakeBaseClobClient(
        [{"data": [], "next_cursor": str(index + 1)} for index in range(prefix_length)]
    )
    async with FakeAsyncRedis() as redis:
        sync = MarketMetadataSync(redis, _client(sdk), gamma_client=FakeGammaClient())
        with contextlib.suppress(MetadataSyncError):
            await sync.start()
        await sync.stop()
        sdk.pages.append({"data": [], "next_cursor": TERMINAL_CURSOR})
        sdk.page_requests.clear()
        restarted = MarketMetadataSync(redis, _client(sdk), gamma_client=FakeGammaClient())

        # Act
        await restarted.force_sync()

    # Assert
    assert sdk.page_requests == [str(prefix_length)]


async def test_repeated_cursor_ends_the_listing_attempt(fake_redis: FakeAsyncRedis) -> None:
    # Arrange
    page: dict[str, object] = {"data": [], "next_cursor": "next"}
    sdk = FakeBaseClobClient([page, page])
    sync = MarketMetadataSync(fake_redis, _client(sdk), gamma_client=FakeGammaClient())

    # Act / Assert
    with pytest.raises(MetadataSyncError, match="CLOB listing returned a repeated cursor"):
        await asyncio.wait_for(sync.force_sync(), timeout=10)


async def test_background_refresh_recovers_from_a_failed_initial_listing(
    fake_redis: FakeAsyncRedis,
) -> None:
    # Arrange
    finished = asyncio.Event()
    sdk = FakeBaseClobClient([{"data": [], "next_cursor": "next"}])
    sync = MarketMetadataSync(
        fake_redis,
        _client(sdk),
        gamma_client=FakeGammaClient(),
        sync_interval_seconds=1,
        on_sync_complete=lambda _stats: finished.set(),
    )
    with contextlib.suppress(MetadataSyncError):
        await sync.start()
    sdk.pages.append({"data": [], "next_cursor": TERMINAL_CURSOR})

    # Act
    try:
        await asyncio.wait_for(finished.wait(), timeout=10)
    finally:
        await sync.stop()

    # Assert
    assert sync.stats.last_error is None


async def test_stop_after_initial_crawl_is_cancelled(fake_redis: FakeAsyncRedis) -> None:
    # Arrange
    started = asyncio.Event()
    release = threading.Event()
    sdk = FakeBaseClobClient()
    sdk.crawl_gate = release
    sync = MarketMetadataSync(
        fake_redis,
        _client(sdk),
        gamma_client=FakeGammaClient(),
        on_state_change=lambda _state: started.set(),
    )
    startup = asyncio.create_task(sync.start())

    # Act
    try:
        await asyncio.wait_for(started.wait(), timeout=10)
        startup.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await startup
        await sync.stop()
    finally:
        release.set()

    # Assert
    assert sync.state == SyncState.STOPPED


@pytest.mark.parametrize(
    ("recover", "expected"),
    [(False, "Market metadata sync: All 1 attempts failed for get_markets_page"), (True, None)],
)
async def test_health_reports_metadata_failure_until_recovery(
    fake_redis: FakeAsyncRedis, recover: bool, expected: str | None
) -> None:
    # Arrange
    sdk = FakeBaseClobClient()
    sdk.markets_error = RuntimeError("listing unavailable")
    settings = make_test_settings(persist_assessments=False).model_copy(
        update={"health_host": "127.0.0.1", "health_port": 0}
    )
    pipeline = await wire_pipeline(
        settings,
        redis=fake_redis,
        eth=FakeEth(),
        clob=sdk,
        clob_max_retries=0,
    )
    sync = pipeline.metadata_sync
    if sync is None:
        pytest.fail("The test pipeline did not install a metadata synchronizer")

    # Act
    await pipeline.start()
    try:
        async with asyncio.timeout(10):
            while pipeline.stats.errors == 0:
                await asyncio.sleep(0.01)
        if recover:
            sdk.markets_error = None
            await sync.force_sync()
        port = pipeline.health_monitor.http_addresses[0][1]
        async with (
            ClientSession() as session,
            session.get(f"http://127.0.0.1:{port}/health") as response,
        ):
            body = await response.json()
    finally:
        await pipeline.stop()

    # Assert
    assert body["last_error"] == expected


def _market_row(condition_id: str) -> dict[str, object]:
    return {
        "condition_id": condition_id,
        "tokens": [{"token_id": f"t-{condition_id}", "outcome": "Yes"}],
    }


def _fail_key_once(redis: FakeAsyncRedis, monkeypatch: pytest.MonkeyPatch, target_key: str) -> None:
    original_setex = redis.setex
    should_fail = iter([True])

    async def failing_setex(name: KeyT, time: ExpiryT, value: EncodableT) -> bool:
        if name == target_key and next(should_fail, False):
            raise ConnectionError("simulated redis write failure")
        return bool(await original_setex(name, time, value))

    monkeypatch.setattr(redis, "setex", failing_setex)


@pytest.mark.parametrize(
    ("pages", "fail_cid", "expected_saved_cursor", "expected_replay_cursors"),
    [
        (
            [
                {"data": [_market_row("m1"), _market_row("m2")], "next_cursor": "p2"},
                {"data": [_market_row("m3")], "next_cursor": TERMINAL_CURSOR},
            ],
            "m2",
            None,
            [None, "p2"],
        ),
        (
            [
                {"data": [_market_row("m1")], "next_cursor": "p2"},
                {"data": [_market_row("m2"), _market_row("m3")], "next_cursor": "p3"},
                {"data": [_market_row("m4")], "next_cursor": TERMINAL_CURSOR},
            ],
            "m3",
            "p2",
            ["p2", "p3"],
        ),
        (
            [
                {"data": [_market_row("m1")], "next_cursor": "p2"},
                {"data": [_market_row("m2"), _market_row("m3")], "next_cursor": TERMINAL_CURSOR},
            ],
            "m3",
            "p2",
            ["p2"],
        ),
    ],
    ids=["first-page", "middle-page", "resumed-terminal-page"],
)
async def test_partial_page_write_retains_checkpoint_and_replays_on_next_pass(
    fake_redis: FakeAsyncRedis,
    monkeypatch: pytest.MonkeyPatch,
    pages: list[dict[str, object]],
    fail_cid: str,
    expected_saved_cursor: str | None,
    expected_replay_cursors: list[str | None],
) -> None:
    # Arrange
    sdk = FakeBaseClobClient(pages)
    sync = MarketMetadataSync(fake_redis, _client(sdk), gamma_client=FakeGammaClient())
    cursor_key = f"metadata-sync:{DEFAULT_REDIS_KEY_PREFIX}:listing-cursor"
    _fail_key_once(fake_redis, monkeypatch, f"{DEFAULT_REDIS_KEY_PREFIX}{fail_cid}")

    # Act
    with pytest.raises(MetadataSyncError, match="incomplete"):
        await sync.force_sync()
    saved_after_failure = await fake_redis.get(cursor_key)
    decoded_saved = (
        saved_after_failure.decode()
        if isinstance(saved_after_failure, bytes)
        else saved_after_failure
    )
    sdk.page_requests.clear()
    await sync.force_sync()
    replayed_market = await sync.get_cached_market(fail_cid)

    # Assert
    assert (decoded_saved, sdk.page_requests, replayed_market is not None) == (
        expected_saved_cursor,
        expected_replay_cursors,
        True,
    )


@given(st.integers(min_value=0, max_value=3))
async def test_any_failed_market_in_page_replays_entire_page(failed_index: int) -> None:
    # Arrange
    cids = [f"m{idx}" for idx in range(4)]
    pages = [
        {"data": [_market_row(cid) for cid in cids], "next_cursor": "p2"},
        {"data": [_market_row("tail")], "next_cursor": TERMINAL_CURSOR},
    ]
    sdk = FakeBaseClobClient(pages)
    async with FakeAsyncRedis() as redis:
        sync = MarketMetadataSync(redis, _client(sdk), gamma_client=FakeGammaClient())
        with pytest.MonkeyPatch.context() as patch:
            _fail_key_once(redis, patch, f"{DEFAULT_REDIS_KEY_PREFIX}{cids[failed_index]}")
            # Act
            with contextlib.suppress(MetadataSyncError):
                await sync.force_sync()
            first_requests = list(sdk.page_requests)
            sdk.page_requests.clear()
            await sync.force_sync()
        cached_ids = {cid for cid in (*cids, "tail") if await sync.get_cached_market(cid)}

    # Assert
    assert (first_requests, sdk.page_requests, cached_ids) == (
        [None],
        [None, "p2"],
        {*cids, "tail"},
    )


@pytest.mark.parametrize(
    ("saved_cursor", "loop_pages"),
    [
        (
            None,
            [
                {"data": [_market_row("m1")], "next_cursor": "c1"},
                {"data": [_market_row("m2")], "next_cursor": "c1"},
            ],
        ),
        (
            "c1",
            [
                {"data": [_market_row("m0")], "next_cursor": "c1"},
                {"data": [_market_row("m1")], "next_cursor": "c1"},
            ],
        ),
        (
            None,
            [
                {"data": [_market_row("m1")], "next_cursor": "c1"},
                {"data": [_market_row("m2")], "next_cursor": "c2"},
                {"data": [_market_row("m3")], "next_cursor": "c1"},
            ],
        ),
    ],
    ids=["same-pass-repeat", "resumed-repeat", "multi-hop-loop"],
)
async def test_repeated_cursor_clears_checkpoint_and_restarts_from_head(
    fake_redis: FakeAsyncRedis,
    saved_cursor: str | None,
    loop_pages: list[dict[str, object]],
) -> None:
    # Arrange
    cursor_key = f"metadata-sync:{DEFAULT_REDIS_KEY_PREFIX}:listing-cursor"
    if saved_cursor is not None:
        await fake_redis.setex(cursor_key, 600, saved_cursor)
    sdk = FakeBaseClobClient(loop_pages)
    sync = MarketMetadataSync(fake_redis, _client(sdk), gamma_client=FakeGammaClient())

    # Act
    with pytest.raises(MetadataSyncError, match="CLOB listing returned a repeated cursor"):
        await sync.force_sync()
    saved_after_loop = await fake_redis.get(cursor_key)
    sdk.pages = [{"data": [_market_row("fresh")], "next_cursor": TERMINAL_CURSOR}]
    sdk.page_requests.clear()
    await sync.force_sync()
    fresh = await sync.get_cached_market("fresh")

    # Assert
    assert (saved_after_loop, sdk.page_requests, fresh is not None) == (None, [None], True)
