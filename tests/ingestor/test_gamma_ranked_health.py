"""Offline regressions for surfacing ordinary Gamma ranked-read outages in /health (#500)."""

from __future__ import annotations

import asyncio
import threading
from collections.abc import Callable

import httpx
import pytest
from fakeredis import FakeAsyncRedis
from hypothesis import given
from hypothesis import strategies as st

from polymarket_insider_tracker.ingestor import metadata_sync as metadata_sync_module
from polymarket_insider_tracker.ingestor.gamma_client import (
    RANKED_PAGE_COUNT,
    GammaClient,
    GammaClientError,
)
from polymarket_insider_tracker.ingestor.gamma_volume_refresh import GammaVolumeRefresh
from polymarket_insider_tracker.ingestor.volume_store import VolumeStore
from tests.fakes import pipeline as pipeline_fakes
from tests.fakes import run_until
from tests.fakes.clob import FakeBaseClobClient
from tests.fakes.pipeline import WiredPipeline, make_test_settings, wire_pipeline
from tests.fakes.web3 import FakeEth

RankedResponder = Callable[[httpx.Request], httpx.Response]


def _status_response(status: int, body: object = None) -> RankedResponder:
    def respond(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(status, json=body)

    return respond


def _raising_response(exc: Exception) -> RankedResponder:
    def respond(_request: httpx.Request) -> httpx.Response:
        raise exc

    return respond


@pytest.mark.parametrize(
    ("ranked_responder", "expected_error"),
    [
        (
            _status_response(503, {"error": "unavailable"}),
            "gamma ranked refresh failed: gamma markets failed after 2 attempts",
        ),
        (
            _raising_response(httpx.ReadTimeout("timed out")),
            "gamma ranked refresh failed: gamma markets failed after 2 attempts",
        ),
        (
            _raising_response(httpx.ConnectError("connection refused")),
            "gamma ranked refresh failed: gamma markets failed after 2 attempts",
        ),
        (
            _status_response(404, {"error": "not found"}),
            "gamma ranked refresh failed: gamma markets query failed (HTTP 404)",
        ),
        (
            _status_response(422, {"error": "invalid"}),
            "gamma ranked refresh failed: gamma markets query rejected (HTTP 422)",
        ),
        (
            _status_response(200, {"unexpected": []}),
            "gamma ranked refresh failed: Unexpected gamma ranked markets response shape",
        ),
    ],
    ids=["http-503", "timeout", "connect-error", "http-404", "http-422", "malformed"],
)
async def test_ordinary_ranked_outage_records_error_and_continues_keyset(
    fake_redis: FakeAsyncRedis,
    ranked_responder: RankedResponder,
    expected_error: str,
) -> None:
    # Arrange
    keyset_calls = 0

    def respond(request: httpx.Request) -> httpx.Response:
        nonlocal keyset_calls
        if request.url.path == "/markets":
            return ranked_responder(request)
        keyset_calls += 1
        return httpx.Response(200, json={"markets": []})

    async with httpx.AsyncClient(
        base_url="https://test.invalid", transport=httpx.MockTransport(respond)
    ) as http:
        gamma = GammaClient(http_client=http, max_retries=2, retry_base_delay_seconds=0)
        refresh = GammaVolumeRefresh(gamma, VolumeStore(fake_redis))

        # Act
        await refresh.refresh_once()

    # Assert
    assert (refresh.last_error, keyset_calls) == (expected_error, 1)


@given(st.integers(min_value=1, max_value=RANKED_PAGE_COUNT - 1))
async def test_partial_ranked_failure_preserves_early_pages_and_records_error(
    failed_page: int,
) -> None:
    # Arrange
    def respond(request: httpx.Request) -> httpx.Response:
        if request.url.path != "/markets":
            return httpx.Response(200, json={"markets": [{"conditionId": "m0", "volume24hr": 1}]})
        page = int(request.url.params["offset"]) // 100
        if page == failed_page:
            return httpx.Response(422)
        return httpx.Response(200, json=[{"conditionId": f"m{page}", "volume24hr": 10_000}])

    async with (
        FakeAsyncRedis() as redis,
        httpx.AsyncClient(
            base_url="https://test.invalid", transport=httpx.MockTransport(respond)
        ) as http,
    ):
        with pytest.warns(DeprecationWarning, match="sequential"):
            gamma = GammaClient(http_client=http, page_concurrency=1, retry_base_delay_seconds=0)
        store = VolumeStore(redis)
        refresh = GammaVolumeRefresh(gamma, store)

        # Act
        await refresh.refresh_once()
        record = await store.read("m0")

    # Assert
    assert (refresh.last_error, record.observation.raw if record else None) == (
        "gamma ranked refresh failed: gamma markets query rejected (HTTP 422)",
        10_000,
    )


async def test_ordinary_outage_retains_error_until_a_ranked_round_succeeds(
    fake_redis: FakeAsyncRedis,
) -> None:
    # Arrange
    responders: dict[str, RankedResponder] = {
        "unexpected": _raising_response(OSError("too many open files")),
        "outage": _status_response(503),
        "ok": _status_response(200, []),
    }
    mode = "unexpected"

    def respond(request: httpx.Request) -> httpx.Response:
        if request.url.path != "/markets":
            return httpx.Response(200, json={"markets": []})
        return responders[mode](request)

    async with httpx.AsyncClient(
        base_url="https://test.invalid", transport=httpx.MockTransport(respond)
    ) as http:
        gamma = GammaClient(http_client=http, max_retries=1, retry_base_delay_seconds=0)
        refresh = GammaVolumeRefresh(gamma, VolumeStore(fake_redis))

        # Act
        await refresh.refresh_once()
        after_unexpected = refresh.last_error
        mode = "outage"
        await refresh.refresh_once()
        after_outage = refresh.last_error
        mode = "ok"
        await refresh.refresh_once()
        after_recovery = refresh.last_error

    # Assert
    assert (after_unexpected, after_outage, after_recovery) == (
        "gamma ranked refresh failed: too many open files",
        "gamma ranked refresh failed: gamma markets failed after 1 attempts",
        None,
    )


async def test_ordinary_ranked_error_redacts_credentials(fake_redis: FakeAsyncRedis) -> None:
    # Arrange
    def respond(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/markets":
            raise GammaClientError(
                "failed at https://user:topsecret@gamma.invalid/markets?api_key=leakme"
            )
        return httpx.Response(200, json={"markets": []})

    async with httpx.AsyncClient(
        base_url="https://test.invalid", transport=httpx.MockTransport(respond)
    ) as http:
        gamma = GammaClient(http_client=http, max_retries=1, retry_base_delay_seconds=0)
        refresh = GammaVolumeRefresh(gamma, VolumeStore(fake_redis))

        # Act
        await refresh.refresh_once()

    # Assert
    assert refresh.last_error == (
        "gamma ranked refresh failed: "
        "failed at https://user:***@gamma.invalid/***path***?api_key=***"
    )


async def _get_health_error(port: int) -> str | None:
    async with httpx.AsyncClient(trust_env=False) as client:
        response = await client.get(f"http://127.0.0.1:{port}/health")
    value = response.json()["last_error"]
    return str(value) if value is not None else None


def _record_optional_error(pipeline: WiredPipeline, message: str | None) -> None:
    if message is not None:
        pipeline.record_processing_error(message)


class _FastGammaVolumeRefresh(GammaVolumeRefresh):
    """Uses a short refresh interval so recovery rounds run on the real scheduler."""

    def __init__(
        self,
        gamma: GammaClient,
        store: VolumeStore,
        *,
        interval_seconds: float = 0.01,
    ) -> None:
        super().__init__(gamma, store, interval_seconds=min(interval_seconds, 0.01))


class _HealthGammaScenario:
    """Tracks full ranked-then-keyset rounds so recovery fires only after a clean 200 round."""

    def __init__(self) -> None:
        self.ranked_status = 503
        self.round_saw_error = False
        self.first_round_done = asyncio.Event()
        self.recovered_round_done = asyncio.Event()
        self.release_clob = threading.Event()

    def _ranked_response(self) -> httpx.Response:
        status = self.ranked_status
        if status != 200:
            self.round_saw_error = True
            return httpx.Response(status)
        return httpx.Response(200, json=[])

    def respond(self, request: httpx.Request) -> httpx.Response:
        if request.url.path == "/markets":
            return self._ranked_response()
        self.release_clob.set()
        self.first_round_done.set()
        if not self.round_saw_error and self.ranked_status == 200:
            self.recovered_round_done.set()
        self.round_saw_error = False
        return httpx.Response(200, json={"markets": []})


@pytest.mark.parametrize(
    ("clob_error", "processing_error", "expected_during_outage", "expected_after_recovery"),
    [
        (
            None,
            None,
            "gamma ranked refresh failed: gamma markets failed after 1 attempts",
            None,
        ),
        (
            None,
            "trade processing failed",
            "gamma ranked refresh failed: gamma markets failed after 1 attempts",
            "trade processing failed",
        ),
        (
            ConnectionError("CLOB unavailable"),
            None,
            "Market metadata sync: All 1 attempts failed for get_markets_page. "
            "gamma ranked refresh failed: gamma markets failed after 1 attempts",
            "Market metadata sync: All 1 attempts failed for get_markets_page",
        ),
    ],
    ids=["standalone", "outranks-processing-error", "combines-with-clob-error"],
)
async def test_health_surfaces_ordinary_ranked_outage_and_clears_on_recovery(
    fake_redis: FakeAsyncRedis,
    monkeypatch: pytest.MonkeyPatch,
    clob_error: Exception | None,
    processing_error: str | None,
    expected_during_outage: str,
    expected_after_recovery: str | None,
) -> None:
    # Arrange
    scenario = _HealthGammaScenario()
    clob = FakeBaseClobClient()
    clob.markets_error = clob_error

    async with httpx.AsyncClient(
        base_url="https://test.invalid", transport=httpx.MockTransport(scenario.respond)
    ) as http:
        gamma = GammaClient(http_client=http, max_retries=1, retry_base_delay_seconds=0)
        monkeypatch.setattr(pipeline_fakes, "FakeGammaClient", lambda: gamma)
        monkeypatch.setattr(metadata_sync_module, "GammaVolumeRefresh", _FastGammaVolumeRefresh)
        pipeline = await wire_pipeline(
            make_test_settings().model_copy(update={"health_host": "127.0.0.1", "health_port": 0}),
            redis=fake_redis,
            eth=FakeEth(),
            clob=clob,
            clob_max_retries=0,
            crawl_gate=scenario.release_clob,
        )

        # Act
        await pipeline.start()
        try:
            await asyncio.wait_for(scenario.first_round_done.wait(), timeout=5)
            _record_optional_error(pipeline, processing_error)
            await run_until(lambda: clob_error is None or pipeline.stats.errors > 0)
            port = pipeline.health_monitor.http_addresses[0][1]
            during_outage = await _get_health_error(port)

            scenario.ranked_status = 200
            await asyncio.wait_for(scenario.recovered_round_done.wait(), timeout=5)
            after_recovery = await _get_health_error(port)
        finally:
            scenario.release_clob.set()
            await pipeline.stop()

    # Assert
    assert (during_outage, after_recovery) == (expected_during_outage, expected_after_recovery)
