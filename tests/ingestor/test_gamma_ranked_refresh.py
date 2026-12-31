"""Offline freshness and coverage at the default Gamma crawl pace."""

import asyncio
from datetime import UTC, datetime, timedelta

import httpx
import pytest
from fakeredis import FakeAsyncRedis
from hypothesis import given
from hypothesis import strategies as st

from polymarket_insider_tracker.detector.volume_state import VolumeState, classify_volume
from polymarket_insider_tracker.ingestor.gamma_client import RANKED_PAGE_COUNT, GammaClient
from polymarket_insider_tracker.ingestor.gamma_volume_refresh import (
    DEFAULT_GAMMA_REFRESH_INTERVAL_SECONDS,
    GammaVolumeRefresh,
)
from polymarket_insider_tracker.ingestor.volume_store import VolumeStore
from tests.ingestor.test_gamma_volume_refresh import ManualClock

START = datetime(2026, 12, 31, tzinfo=UTC)
PAGE_SIZE = 100
BUSY_MARKET = "0"


@given(st.integers(min_value=0, max_value=RANKED_PAGE_COUNT - 1))
async def test_ranked_page_error_is_reported_after_the_other_pages_finish(failed_page: int) -> None:
    # Arrange
    order: list[str] = []
    sibling_finished = asyncio.Event()
    sibling_page = (failed_page + 1) % RANKED_PAGE_COUNT

    async def respond(request: httpx.Request) -> httpx.Response:
        page_index = int(request.url.params["offset"]) // PAGE_SIZE
        if page_index == failed_page:
            raise RecursionError("ranked response nesting exceeded the decoder limit")
        if page_index == sibling_page:
            await asyncio.sleep(0.01)
            order.append("sibling finished")
            sibling_finished.set()
        return httpx.Response(200, json=[])

    # Act
    async with httpx.AsyncClient(
        base_url="https://test.invalid", transport=httpx.MockTransport(respond)
    ) as http:
        try:
            await GammaClient(http_client=http).get_ranked_market_stats()
        except RecursionError:
            order.append("failure reported")
        await asyncio.wait_for(sibling_finished.wait(), timeout=1)

    # Assert
    assert order == ["sibling finished", "failure reported"]


class Catalog:
    """An invented open catalog with a legacy ranked window and opaque keyset cursors."""

    def __init__(self, total: int, clock: ManualClock, page_seconds: float = 1) -> None:
        self.total = total
        self.clock = clock
        self.page_seconds = page_seconds
        self.covered: set[str] = set()
        self.ranked_offsets: list[int] = []
        self.keyset_finished: datetime | None = None
        self.segment_started: datetime | None = None

    def _rows(self, start: int, limit: int) -> list[dict[str, str | int]]:
        return [
            {"conditionId": str(index), "volume24hr": 1_000_000 - index}
            for index in range(start, min(start + limit, self.total))
        ]

    def _ranked(self, params: httpx.QueryParams) -> httpx.Response:
        offset = int(params["offset"])
        self.ranked_offsets.append(offset)
        if offset % (5 * PAGE_SIZE) == 0:
            self.clock.advance(self.page_seconds)
        if offset > 2000:
            return httpx.Response(422)
        if params != httpx.QueryParams(
            limit=PAGE_SIZE,
            offset=offset,
            active="true",
            closed="false",
            order="volume24hr",
            ascending="false",
        ):
            return httpx.Response(400)
        return httpx.Response(200, json=self._rows(offset, PAGE_SIZE))

    def respond(self, request: httpx.Request) -> httpx.Response:
        params = request.url.params
        if request.url.path == "/markets":
            return self._ranked(params)
        if request.url.path != "/markets/keyset":
            return httpx.Response(404)
        return self._keyset(params)

    def _keyset(self, params: httpx.QueryParams) -> httpx.Response:
        if self.segment_started is None:
            self.segment_started = self.clock.now()
        self.clock.advance(self.page_seconds)
        start = int(params.get("after_cursor", "page:0").removeprefix("page:"))
        rows = self._rows(start, int(params["limit"]))
        self.covered.update(str(row["conditionId"]) for row in rows)
        end = start + len(rows)
        if end < self.total:
            return httpx.Response(200, json={"markets": rows, "next_cursor": f"page:{end}"})
        self.keyset_finished = self.clock.now()
        return httpx.Response(200, json={"markets": rows})


async def _busy_state(store: VolumeStore, clock: ManualClock) -> VolumeState:
    record = await store.read(BUSY_MARKET)
    return classify_volume(record.observation if record else None, evaluated_at=clock.now()).state


async def _run_lap(
    refresh: GammaVolumeRefresh, catalog: Catalog, store: VolumeStore
) -> set[VolumeState]:
    states: set[VolumeState] = set()
    for _ in range(25):
        catalog.segment_started = None
        await refresh.refresh_once()
        start_of_pause = catalog.segment_started or catalog.clock.now()
        next_cycle = start_of_pause + timedelta(seconds=DEFAULT_GAMMA_REFRESH_INTERVAL_SECONDS)
        catalog.clock.advance((next_cycle - catalog.clock.now()).total_seconds())
        states.add(await _busy_state(store, catalog.clock))
        if catalog.keyset_finished is not None:
            return states
    raise AssertionError("keyset crawl did not finish in 25 cycles")


@pytest.mark.parametrize(
    ("total", "expected_seconds", "expected_batches"),
    [(2000, 25, 1), (15000, 935, 6), (60000, 3725, 21)],
)
async def test_ranked_and_keyset_rotation(
    fake_redis: FakeAsyncRedis, total: int, expected_seconds: int, expected_batches: int
) -> None:
    # Arrange
    clock = ManualClock(START)
    catalog = Catalog(total, clock)
    store = VolumeStore(fake_redis)
    async with httpx.AsyncClient(
        base_url="https://test.invalid", transport=httpx.MockTransport(catalog.respond)
    ) as http:
        refresh = GammaVolumeRefresh(GammaClient(http_client=http, clock=clock.now), store)

        # Act
        states = await _run_lap(refresh, catalog, store)
        elapsed = ((catalog.keyset_finished or START) - START).total_seconds()

    # Assert
    assert (states, catalog.covered, elapsed, catalog.ranked_offsets) == (
        {VolumeState.AVAILABLE},
        {str(index) for index in range(total)},
        expected_seconds,
        list(range(0, 2100, PAGE_SIZE)) * expected_batches,
    )


@given(st.integers(min_value=0, max_value=20))
async def test_ranked_failure_keeps_successful_pages_before_rejection(failed_page: int) -> None:
    # Arrange
    def respond(request: httpx.Request) -> httpx.Response:
        page = int(request.url.params["offset"]) // PAGE_SIZE
        if page == failed_page:
            return httpx.Response(422)
        return httpx.Response(200, json=[{"conditionId": str(page)}])

    async with httpx.AsyncClient(
        base_url="https://test.invalid", transport=httpx.MockTransport(respond)
    ) as http:
        with pytest.warns(DeprecationWarning, match="sequential"):
            gamma = GammaClient(http_client=http, page_concurrency=1)

        # Act
        stats = await gamma.get_ranked_market_stats()

    # Assert
    assert set(stats) == {str(index) for index in range(failed_page)}


async def test_slow_keyset_does_not_delay_next_ranked_refresh(fake_redis: FakeAsyncRedis) -> None:
    # Arrange
    ranked_again = asyncio.Event()
    parked_keyset = asyncio.Event()
    errors_at_next_ranked: list[str | None] = []

    async def respond(request: httpx.Request) -> httpx.Response:
        if request.url.path != "/markets":
            parked_keyset.set()
            await asyncio.Event().wait()
            raise AssertionError("the parked request must be cancelled")
        if parked_keyset.is_set():
            errors_at_next_ranked.append(refresh.last_error)
            ranked_again.set()
        return httpx.Response(200, json=[])

    async with httpx.AsyncClient(
        base_url="https://test.invalid", transport=httpx.MockTransport(respond)
    ) as http:
        refresh = GammaVolumeRefresh(
            GammaClient(http_client=http), VolumeStore(fake_redis), interval_seconds=0.02
        )

        # Act
        refresh.start()
        try:
            await asyncio.wait_for(ranked_again.wait(), timeout=5)
        finally:
            await refresh.stop()

    # Assert
    assert (ranked_again.is_set(), set(errors_at_next_ranked)) == (True, {None})


@pytest.mark.parametrize(
    ("ranked_status", "ranked_body", "expected_raw"),
    [
        (200, [{"conditionId": BUSY_MARKET, "volume24hr": 900_000}], 900_000),
        (422, [], None),
        (200, {"unexpected": []}, None),
    ],
    ids=["ranked", "rejected", "malformed"],
)
async def test_keyset_preserves_a_successful_ranked_observation(
    fake_redis: FakeAsyncRedis, ranked_status: int, ranked_body: object, expected_raw: int | None
) -> None:
    # Arrange
    def respond(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/markets":
            return httpx.Response(ranked_status, json=ranked_body)
        return httpx.Response(200, json={"markets": [{"conditionId": BUSY_MARKET}]})

    store = VolumeStore(fake_redis)
    async with httpx.AsyncClient(
        base_url="https://test.invalid", transport=httpx.MockTransport(respond)
    ) as http:
        refresh = GammaVolumeRefresh(GammaClient(http_client=http), store)

        # Act
        await refresh.refresh_once()
        record = await store.read(BUSY_MARKET)

    # Assert
    actual = (record is not None, record.observation.raw if record else None)
    assert actual == (True, expected_raw)
