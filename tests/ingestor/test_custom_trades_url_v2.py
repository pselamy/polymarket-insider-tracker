"""Custom ``POLYMARKET_TRADES_URL`` Data API v2 envelope routing and fail-closed contract (#289).

Every test follows Constitution rule 11: arrange-act-assert with exactly one assertion per test
case, Hypothesis property-based tests for the universal routing and fail-closed invariants, zero
network access, and whole-state Redis comparison whenever untouched state is asserted.
"""

from __future__ import annotations

import asyncio
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import httpx
from fakeredis import FakeAsyncRedis
from hypothesis import given, settings
from hypothesis import strategies as st
from pydantic import ValidationError

from polymarket_insider_tracker.config import PolymarketSettings
from polymarket_insider_tracker.endpoints import OFFICIAL_V1_TRADES_URL
from polymarket_insider_tracker.ingestor.acquisition import V2TradesSource, make_trades_source
from polymarket_insider_tracker.ingestor.observation_boundary import Checkpoint
from polymarket_insider_tracker.ingestor.trade_poller import IngestionState, TradePoller
from polymarket_insider_tracker.ingestor.trades_source import TradesTerminalError
from polymarket_insider_tracker.ingestor.v2_page import V2_PAGE_LIMIT
from polymarket_insider_tracker.ingestor.v2_smoke import V2SmokeSource, make_smoke_source
from polymarket_insider_tracker.pipeline import PipelineState
from tests.fakes import (
    FakeClock,
    FakeEth,
    FakeTradesServer,
    FakeV2TradesServer,
    make_test_settings,
    run_until,
    trade_row,
    v2_row,
    wire_pipeline,
)
from tests.fakes.redis_await import (
    keys_matching,
    read_hash,
    read_list,
    scored_members,
    settled,
)
from tests.ingestor._poller_harness import RecordingTradeCallback, build_poller
from tests.tooling.module_loading import load_module

NOW = 1_788_983_720.0
T0 = int(NOW)
SMOKE_PATH = Path(__file__).parents[2] / "scripts" / "trades_smoke.py"
CUSTOM_V1_PATH_URL = "https://proxy.example.com/trades"
CUSTOM_PREFIXED_URL = "https://proxy.example.com/polymarket/custom-trades"
LOCAL_PROXY_URL = "http://localhost:8080/trades"


def _format_host(sub: str, tld: str) -> str:
    return f"{sub}.example.{tld}"


def _format_query(key: str, value: str) -> str:
    return f"?{key}={value}"


_LABEL = st.from_regex(r"[a-z][a-z0-9-]{0,10}[a-z0-9]", fullmatch=True)
_SEGMENT = st.from_regex(r"[a-zA-Z0-9._-]{1,12}", fullmatch=True)
_HOST = st.one_of(
    st.just("localhost"),
    st.just("127.0.0.1"),
    st.builds(_format_host, _LABEL, st.sampled_from(["com", "org", "net"])),
)
_PORT = st.one_of(st.none(), st.integers(min_value=1024, max_value=65535))
_PATH = st.one_of(
    st.just(""),
    st.just("/"),
    st.just("/trades"),
    st.just("/v1/trades"),
    st.just("/v2/trades"),
    st.just("/polymarket/v2/trades"),
    st.lists(_SEGMENT, min_size=1, max_size=4).map(lambda parts: "/" + "/".join(parts)),
)
_QUERY = st.one_of(
    st.just(""),
    st.builds(_format_query, _LABEL, _LABEL),
)


def _assemble_url(scheme: str, host: str, port: int | None, path: str, query: str) -> str:
    authority = f"{host}:{port}" if port is not None else host
    return f"{scheme}://{authority}{path}{query}"


_CUSTOM_HTTP_URLS = st.builds(
    _assemble_url,
    st.sampled_from(["http", "https"]),
    _HOST,
    _PORT,
    _PATH,
    _QUERY,
)


def _json_client(body: object, recorded: list[dict[str, str]] | None = None) -> httpx.AsyncClient:
    def handle(request: httpx.Request) -> httpx.Response:
        if recorded is not None:
            recorded.append(dict(request.url.params.items()))
        return httpx.Response(200, json=body, request=request)

    return httpx.AsyncClient(transport=httpx.MockTransport(handle))


async def _read_redis_entry(redis: FakeAsyncRedis, key: str) -> tuple[str, object]:
    key_type = (await settled(redis.type(key))).decode()
    if key_type == "hash":
        return key_type, await read_hash(redis, key)
    if key_type == "zset":
        return key_type, await scored_members(redis, key)
    if key_type == "list":
        return key_type, await read_list(redis, key)
    return key_type, await settled(redis.get(key))


async def _redis_snapshot(redis: FakeAsyncRedis) -> dict[str, tuple[str, object]]:
    keys = sorted(raw.decode() for raw in await keys_matching(redis, "*"))
    return {key: await _read_redis_entry(redis, key) for key in keys}


async def _anchor_custom_url(
    url: str,
    clock: FakeClock,
    redis: FakeAsyncRedis,
) -> tuple[Checkpoint | None, dict[str, tuple[str, object]]]:
    v2_server = FakeV2TradesServer(clock=clock)
    v2_server.publish(v2_row(trade_row(timestamp=T0 - 61, transaction=1, wallet=1)))
    v2_server.publish(v2_row(trade_row(timestamp=T0 - 1, transaction=2, wallet=2)))
    settings_obj = make_test_settings(trades_url=url).polymarket
    seeder = build_poller(v2_server, clock, redis, settings_obj, RecordingTradeCallback())
    await seeder.run_cycle()
    checkpoint = seeder.boundary.checkpoint
    snapshot = await _redis_snapshot(redis)
    await seeder.stop()
    clock.advance(5)
    return checkpoint, snapshot


async def _run_v1_array_against_anchored(
    url: str,
    redis: FakeAsyncRedis,
    *,
    cycles: int = 1,
    rows: Sequence[dict[str, Any]] | None = None,
) -> tuple[
    TradePoller,
    RecordingTradeCallback,
    FakeTradesServer,
    Checkpoint | None,
    dict[str, tuple[str, object]],
    dict[str, tuple[str, object]],
]:
    clock = FakeClock(NOW)
    before_checkpoint, before_redis = await _anchor_custom_url(url, clock, redis)
    v1_server = FakeTradesServer(clock=clock)
    for row in rows if rows is not None else [trade_row(timestamp=T0 + 1, transaction=9, wallet=9)]:
        v1_server.publish(row)
    callback = RecordingTradeCallback()
    poller = build_poller(
        v1_server,
        clock,
        redis,
        make_test_settings(trades_url=url).polymarket,
        callback,
    )
    for _ in range(cycles):
        await poller.run_cycle()
        clock.advance(5)
    after_redis = await _redis_snapshot(redis)
    return poller, callback, v1_server, before_checkpoint, before_redis, after_redis


async def _fetch_primary_catching_terminal(
    source: V2TradesSource | V2SmokeSource,
) -> TradesTerminalError | None:
    try:
        await source.fetch_primary(boundary_time=None, horizon_seconds=60)
    except TradesTerminalError as exc:
        return exc
    return None


@given(url=_CUSTOM_HTTP_URLS)
@settings(max_examples=50, deadline=None)
def test_any_accepted_custom_url_routes_production_source_to_v2(url: str) -> None:
    # Arrange
    configured = PolymarketSettings.model_validate({"POLYMARKET_TRADES_URL": url})

    async def build() -> object:
        async with _json_client({}) as client:
            return make_trades_source(client, url=configured.trades_url, coverage="all")

    # Act
    source = asyncio.run(build())

    # Assert
    assert type(source) is V2TradesSource


@given(url=_CUSTOM_HTTP_URLS)
@settings(max_examples=50, deadline=None)
def test_any_accepted_custom_url_routes_smoke_source_to_v2(url: str) -> None:
    # Arrange
    configured = PolymarketSettings.model_validate({"POLYMARKET_TRADES_URL": url})

    async def build() -> tuple[object, int]:
        async with _json_client({}) as client:
            return make_smoke_source(client, url=configured.trades_url, coverage="all")

    # Act
    source, page_limit = asyncio.run(build())

    # Assert
    assert (type(source), page_limit) == (V2SmokeSource, V2_PAGE_LIMIT)


@given(url=_CUSTOM_HTTP_URLS)
@settings(max_examples=30, deadline=None)
def test_any_accepted_custom_url_v1_array_fails_closed_in_production_source(url: str) -> None:
    # Arrange
    configured = PolymarketSettings.model_validate({"POLYMARKET_TRADES_URL": url})
    clock = FakeClock(NOW)
    v1_body = [trade_row(timestamp=T0 - 1, transaction=1)]

    async def run() -> TradesTerminalError | None:
        async with _json_client(v1_body) as client:
            source = make_trades_source(
                client,
                url=configured.trades_url,
                coverage="all",
                clock=clock,
                sleeper=clock.sleep,
                random_source=lambda: 0.0,
            )
            return await _fetch_primary_catching_terminal(source)

    # Act
    caught = asyncio.run(run())

    # Assert
    assert (type(caught), getattr(caught, "reason", None)) == (
        TradesTerminalError,
        "incompatible-schema",
    )


@given(url=_CUSTOM_HTTP_URLS)
@settings(max_examples=30, deadline=None)
def test_any_accepted_custom_url_v1_array_fails_closed_in_smoke_source(url: str) -> None:
    # Arrange
    configured = PolymarketSettings.model_validate({"POLYMARKET_TRADES_URL": url})
    clock = FakeClock(NOW)
    v1_body = [trade_row(timestamp=T0 - 1, transaction=1)]

    async def run() -> TradesTerminalError | None:
        async with _json_client(v1_body) as client:
            source, _ = make_smoke_source(
                client,
                url=configured.trades_url,
                coverage="all",
                clock=clock,
                sleeper=clock.sleep,
                random_source=lambda: 0.0,
            )
            return await _fetch_primary_catching_terminal(source)

    # Act
    caught = asyncio.run(run())

    # Assert
    assert (type(caught), getattr(caught, "reason", None), getattr(caught, "status", None)) == (
        TradesTerminalError,
        "incompatible-schema",
        200,
    )


async def test_custom_prefixed_proxy_acquires_v2_trades_through_poller(
    fake_redis: FakeAsyncRedis,
) -> None:
    # Arrange
    clock = FakeClock(NOW)
    server = FakeV2TradesServer(clock=clock)
    server.publish(v2_row(trade_row(timestamp=T0 - 61, transaction=1, wallet=1)))
    server.publish(v2_row(trade_row(timestamp=T0 - 1, transaction=2, wallet=2)))
    callback = RecordingTradeCallback()
    poller = build_poller(
        server,
        clock,
        fake_redis,
        make_test_settings(trades_url=CUSTOM_PREFIXED_URL).polymarket,
        callback,
    )
    await poller.run_cycle()
    clock.advance(5)
    server.publish(v2_row(trade_row(timestamp=T0 + 3, transaction=3, wallet=3)))

    # Act
    await poller.run_cycle()

    # Assert
    assert callback.timestamps() == [T0 + 3]


async def test_custom_non_v2_path_sends_documented_v2_query_parameters() -> None:
    # Arrange
    clock = FakeClock(NOW)
    recorded: list[dict[str, str]] = []
    body: dict[str, object] = {"data": [], "pagination": {"next_cursor": None, "has_more": False}}

    # Act
    async with _json_client(body, recorded) as client:
        source = make_trades_source(
            client,
            url=LOCAL_PROXY_URL,
            coverage="all",
            clock=clock,
            sleeper=clock.sleep,
            random_source=lambda: 0.0,
        )
        await source.fetch_primary(boundary_time=None, horizon_seconds=600)

    # Assert
    assert recorded == [
        {"limit": str(V2_PAGE_LIMIT), "taker_only": "false", "start": "0", "end": str(T0)}
    ]


async def test_anchored_custom_url_v1_array_transitions_poller_to_failed(
    fake_redis: FakeAsyncRedis,
) -> None:
    # Arrange & Act
    poller, _, _, _, _, _ = await _run_v1_array_against_anchored(CUSTOM_V1_PATH_URL, fake_redis)

    # Assert
    assert poller.status.state is IngestionState.FAILED


async def test_anchored_custom_url_v1_array_reports_incompatible_schema_error(
    fake_redis: FakeAsyncRedis,
) -> None:
    # Arrange & Act
    poller, _, _, _, _, _ = await _run_v1_array_against_anchored(CUSTOM_V1_PATH_URL, fake_redis)

    # Assert
    assert "incompatible-schema" in (poller.status.last_error or "")


async def test_anchored_custom_url_v1_array_leaves_entire_redis_state_untouched(
    fake_redis: FakeAsyncRedis,
) -> None:
    # Arrange & Act
    _, _, _, _, before_redis, after_redis = await _run_v1_array_against_anchored(
        CUSTOM_V1_PATH_URL, fake_redis
    )

    # Assert
    assert after_redis == before_redis


async def test_anchored_custom_url_v1_array_leaves_in_memory_checkpoint_untouched(
    fake_redis: FakeAsyncRedis,
) -> None:
    # Arrange & Act
    poller, _, _, before_checkpoint, _, _ = await _run_v1_array_against_anchored(
        CUSTOM_V1_PATH_URL, fake_redis
    )

    # Assert
    assert poller.boundary.checkpoint == before_checkpoint


async def test_anchored_custom_url_v1_array_delivers_zero_trades(
    fake_redis: FakeAsyncRedis,
) -> None:
    # Arrange & Act
    _, callback, _, _, _, _ = await _run_v1_array_against_anchored(CUSTOM_V1_PATH_URL, fake_redis)

    # Assert
    assert callback.trades == []


async def test_anchored_custom_url_v1_array_stops_subsequent_poll_cycles(
    fake_redis: FakeAsyncRedis,
) -> None:
    # Arrange & Act
    _, _, v1_server, _, _, _ = await _run_v1_array_against_anchored(
        CUSTOM_V1_PATH_URL, fake_redis, cycles=3
    )

    # Assert
    assert len(v1_server.requests) == 1


async def test_first_start_custom_url_v1_array_leaves_redis_empty_and_fails(
    fake_redis: FakeAsyncRedis,
) -> None:
    # Arrange
    clock = FakeClock(NOW)
    v1_server = FakeTradesServer(clock=clock)
    v1_server.publish(trade_row(timestamp=T0 - 1, transaction=1, wallet=1))
    poller = build_poller(
        v1_server,
        clock,
        fake_redis,
        make_test_settings(trades_url=LOCAL_PROXY_URL).polymarket,
        RecordingTradeCallback(),
    )

    # Act
    await poller.run_cycle()
    after_redis = await _redis_snapshot(fake_redis)

    # Assert
    assert (poller.status.state, after_redis) == (IngestionState.FAILED, {})


async def test_first_start_custom_url_v1_array_delivers_zero_trades(
    fake_redis: FakeAsyncRedis,
) -> None:
    # Arrange
    clock = FakeClock(NOW)
    v1_server = FakeTradesServer(clock=clock)
    v1_server.publish(trade_row(timestamp=T0 - 1, transaction=1, wallet=1))
    callback = RecordingTradeCallback()
    poller = build_poller(
        v1_server,
        clock,
        fake_redis,
        make_test_settings(trades_url=LOCAL_PROXY_URL).polymarket,
        callback,
    )

    # Act
    await poller.run_cycle()

    # Assert
    assert callback.trades == []


async def test_empty_v1_array_on_custom_url_fails_closed_as_incompatible_schema(
    fake_redis: FakeAsyncRedis,
) -> None:
    # Arrange & Act
    poller, _, _, _, _, _ = await _run_v1_array_against_anchored(
        CUSTOM_V1_PATH_URL, fake_redis, rows=[]
    )

    # Assert
    assert (poller.status.state, "incompatible-schema" in (poller.status.last_error or "")) == (
        IngestionState.FAILED,
        True,
    )


async def test_non_envelope_json_object_on_custom_url_leaves_redis_untouched_and_delivers_nothing(
    fake_redis: FakeAsyncRedis,
) -> None:
    # Arrange
    clock = FakeClock(NOW)
    _, before_redis = await _anchor_custom_url(CUSTOM_PREFIXED_URL, clock, fake_redis)
    server = FakeV2TradesServer(clock=clock)
    server.fail_next({"rows": []})
    callback = RecordingTradeCallback()
    poller = build_poller(
        server,
        clock,
        fake_redis,
        make_test_settings(trades_url=CUSTOM_PREFIXED_URL).polymarket,
        callback,
    )

    # Act
    await poller.run_cycle()
    after_redis = await _redis_snapshot(fake_redis)

    # Assert
    assert (poller.status.state, callback.trades, after_redis) == (
        IngestionState.FAILED,
        [],
        before_redis,
    )


async def test_smoke_script_custom_non_v2_path_accepts_v2_envelope() -> None:
    # Arrange
    smoke = load_module("trades_smoke_custom_v2_pass", SMOKE_PATH, register=True)
    clock = FakeClock(NOW)
    server = FakeV2TradesServer(clock=clock)
    server.publish(v2_row(trade_row(timestamp=T0 - 1, transaction=1)))

    # Act
    records = await smoke.run_smoke(
        server.client(),
        url=CUSTOM_PREFIXED_URL,
        coverage_modes=["all"],
        window_seconds=5,
        clock=clock,
        sleeper=clock.sleep,
        random_source=lambda: 0.0,
    )

    # Assert
    assert (records[0].case, records[0].passed, smoke.exit_code_for(records)) == (
        "valid-wallet-bearing",
        True,
        smoke.EXIT_PASSED,
    )


async def test_smoke_script_custom_url_v1_array_fails_with_incompatible_schema() -> None:
    # Arrange
    smoke = load_module("trades_smoke_custom_v1_fail", SMOKE_PATH, register=True)
    clock = FakeClock(NOW)
    v1_server = FakeTradesServer(clock=clock)
    v1_server.publish(trade_row(timestamp=T0 - 1, transaction=1))

    # Act
    records = await smoke.run_smoke(
        v1_server.client(),
        url=CUSTOM_V1_PATH_URL,
        coverage_modes=["all"],
        window_seconds=5,
        clock=clock,
        sleeper=clock.sleep,
        random_source=lambda: 0.0,
    )

    # Assert
    assert (
        records[0].case,
        records[0].passed,
        records[0].http_status,
        smoke.exit_code_for(records),
    ) == ("incompatible-schema", False, 200, smoke.EXIT_FAILED)


async def test_pipeline_custom_url_v1_array_marks_readiness_down(
    fake_redis: FakeAsyncRedis,
    unused_tcp_port: int,
) -> None:
    # Arrange
    clock = FakeClock(NOW)
    v1_server = FakeTradesServer(clock=clock)
    v1_server.publish(trade_row(timestamp=T0 - 1, transaction=1))
    pipeline = await wire_pipeline(
        make_test_settings(trades_url=CUSTOM_V1_PATH_URL, health_port=unused_tcp_port),
        redis=fake_redis,
        eth=FakeEth(),
        trades=v1_server,
        poll_clock=clock,
    )

    # Act
    await pipeline.start()
    try:
        await run_until(lambda: pipeline.state is PipelineState.ERROR)
        ready, reason, components = await pipeline.check_readiness()
        state = pipeline.state
    finally:
        await pipeline.stop()

    # Assert
    assert (state, ready, reason, components.get("ingestion")) == (
        PipelineState.ERROR,
        False,
        "ingestion_worker_failed",
        "down",
    )


def test_retired_official_v1_url_still_rejected_at_configuration_load() -> None:
    # Arrange
    caught: ValidationError | None = None

    # Act
    try:
        PolymarketSettings.model_validate({"POLYMARKET_TRADES_URL": OFFICIAL_V1_TRADES_URL})
    except ValidationError as exc:
        caught = exc

    # Assert
    assert isinstance(caught, ValidationError)
