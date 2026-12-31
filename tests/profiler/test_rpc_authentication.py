"""Offline regression coverage for Polygon RPC auth rejection and failover (#437, #468)."""

import asyncio
import itertools
import logging
import socket
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import suppress
from dataclasses import dataclass
from decimal import Decimal

import httpx
import pytest
from aiohttp import ClientResponseError, ClientSession, ClientTimeout, RequestInfo, web
from aiohttp.test_utils import TestServer
from eth_typing import ChecksumAddress
from fakeredis import FakeAsyncRedis
from hypothesis import given, settings
from hypothesis import strategies as st
from multidict import CIMultiDict, CIMultiDictProxy
from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import AsyncEngine
from web3.providers import AsyncHTTPProvider
from yarl import URL

from polymarket_insider_tracker import pipeline_components
from polymarket_insider_tracker.ingestor import clob_client as clob_client_module
from polymarket_insider_tracker.ingestor.metadata_sync import MetadataSyncError
from polymarket_insider_tracker.pipeline import Pipeline
from polymarket_insider_tracker.profiler import chain
from polymarket_insider_tracker.profiler.analyzer import WalletAnalyzer
from polymarket_insider_tracker.profiler.chain import (
    PolygonClient,
    RPCAuthenticationError,
    RPCError,
)
from tests.fakes import make_test_settings
from tests.fakes.clob import FakeBaseClobClient
from tests.fakes.health_http import served
from tests.fakes.pipeline import WiredPipeline, wire_pipeline
from tests.fakes.web3 import FakeAsyncWeb3, FakeEth
from tests.integration._journey_harness import make_sample_trade_event


@pytest.fixture
async def rpc_servers(
    request: pytest.FixtureRequest,
    closed_providers: None,
) -> AsyncIterator[tuple[TestServer, list[str]]]:
    """Two HTTP endpoints on loopback with deterministic JSON-RPC responses."""
    del closed_providers
    attempts: list[str] = []
    primary_status, fallback_status = request.param

    async def primary(rpc: web.Request) -> web.Response:
        attempts.append(rpc.path)
        return web.Response(status=primary_status)

    async def fallback(rpc: web.Request) -> web.Response:
        attempts.append(rpc.path)
        if fallback_status is not None:
            return web.Response(status=fallback_status)
        body = await rpc.json()
        result = f"0x{100:064x}" if body["method"] == "eth_call" else "0x89"
        return web.json_response({"jsonrpc": "2.0", "id": body["id"], "result": result})

    app = web.Application()
    app.router.add_post("/primary", primary)
    app.router.add_post("/fallback", fallback)
    server = TestServer(app)
    async with server:
        yield server, attempts


@pytest.fixture
async def closed_providers(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[None]:
    providers: list[AsyncHTTPProvider] = []

    def connect(url: str, *, request_kwargs: dict[str, object]) -> AsyncHTTPProvider:
        provider = AsyncHTTPProvider(url, request_kwargs=request_kwargs)
        providers.append(provider)
        return provider

    monkeypatch.setattr(chain, "AsyncHTTPProvider", connect)
    yield
    for provider in providers:
        await provider.disconnect()


@pytest.mark.parametrize(
    ("rpc_servers", "primary_attempts"),
    [
        ((401, None), 1),
        ((403, None), 1),
        ((429, None), 5),
        ((500, None), 5),
        ((502, None), 5),
        ((503, None), 5),
        ((504, None), 5),
    ],
    indirect=["rpc_servers"],
    ids=["401", "403", "429", "500", "502", "503", "504"],
)
async def test_loopback_failure_uses_fallback(
    rpc_servers: tuple[TestServer, list[str]], primary_attempts: int
) -> None:
    # Arrange
    server, attempts = rpc_servers
    primary_url, fallback_url = (str(server.make_url(path)) for path in ("/primary", "/fallback"))
    client = PolygonClient(primary_url, fallback_rpc_url=fallback_url, max_retries=1)

    # Act
    reachable = (await client.health_check(), await client.health_check())

    # Assert
    assert (reachable, attempts) == (
        (True, True),
        ["/primary"] * primary_attempts + ["/fallback", "/fallback"],
    )


def _closed_loopback_url() -> str:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        port = int(sock.getsockname()[1])
    return f"http://127.0.0.1:{port}/primary"


@pytest.fixture
async def slow_rpc_server(
    monkeypatch: pytest.MonkeyPatch,
) -> AsyncIterator[tuple[TestServer, list[str]]]:
    """Loopback endpoints where ``/primary`` stalls past the client timeout."""
    attempts: list[str] = []
    release = asyncio.Event()
    providers: list[AsyncHTTPProvider] = []

    def connect(url: str, *, request_kwargs: dict[str, object]) -> AsyncHTTPProvider:
        provider = AsyncHTTPProvider(
            url, request_kwargs={**request_kwargs, "timeout": ClientTimeout(total=0.05)}
        )
        providers.append(provider)
        return provider

    async def primary(rpc: web.Request) -> web.Response:
        attempts.append(rpc.path)
        await release.wait()
        return web.Response(status=204)

    async def fallback(rpc: web.Request) -> web.Response:
        attempts.append(rpc.path)
        body = await rpc.json()
        result = f"0x{100:064x}" if body["method"] == "eth_call" else "0x89"
        return web.json_response({"jsonrpc": "2.0", "id": body["id"], "result": result})

    monkeypatch.setattr(chain, "AsyncHTTPProvider", connect)
    app = web.Application()
    app.router.add_post("/primary", primary)
    app.router.add_post("/fallback", fallback)
    server = TestServer(app)
    async with server:
        try:
            yield server, attempts
        finally:
            release.set()
            for provider in providers:
                await provider.disconnect()


@pytest.mark.parametrize("rpc_servers", [(503, None)], indirect=["rpc_servers"])
async def test_refused_primary_connection_uses_fallback(
    rpc_servers: tuple[TestServer, list[str]],
) -> None:
    # Arrange
    server, attempts = rpc_servers
    client = PolygonClient(
        _closed_loopback_url(),
        fallback_rpc_url=str(server.make_url("/fallback")),
        max_retries=1,
    )

    # Act
    nonces = (
        await client.get_transaction_count("0x" + "ab" * 20),
        await client.get_transaction_count("0x" + "cd" * 20),
    )

    # Assert
    assert (nonces, attempts) == ((137, 137), ["/fallback", "/fallback"])


async def test_timed_out_primary_uses_fallback(
    slow_rpc_server: tuple[TestServer, list[str]],
) -> None:
    # Arrange
    server, attempts = slow_rpc_server
    client = PolygonClient(
        str(server.make_url("/primary")),
        fallback_rpc_url=str(server.make_url("/fallback")),
        max_retries=1,
    )

    # Act
    nonces = (
        await client.get_transaction_count("0x" + "ab" * 20),
        await client.get_transaction_count("0x" + "cd" * 20),
    )

    # Assert
    assert (nonces, attempts) == ((137, 137), ["/primary"] * 5 + ["/fallback", "/fallback"])


@pytest.mark.parametrize(
    ("rpc_servers", "primary_attempts"),
    [
        ((429, None), 5),
        ((500, None), 5),
        ((502, None), 5),
        ((503, None), 5),
        ((504, None), 5),
    ],
    indirect=["rpc_servers"],
    ids=["429", "500", "502", "503", "504"],
)
async def test_token_balance_uses_fallback_after_primary_http_error(
    rpc_servers: tuple[TestServer, list[str]], primary_attempts: int
) -> None:
    # Arrange
    server, attempts = rpc_servers
    client = PolygonClient(
        str(server.make_url("/primary")),
        fallback_rpc_url=str(server.make_url("/fallback")),
        max_retries=1,
    )

    # Act
    balance = await client.get_token_balance("0x" + "ab" * 20, "0x" + "cd" * 20)

    # Assert
    assert (balance, attempts.count("/primary"), "/fallback" in attempts) == (
        Decimal(100),
        primary_attempts,
        True,
    )


@pytest.mark.parametrize("rpc_servers", [(503, None)], indirect=["rpc_servers"])
async def test_token_balance_uses_fallback_after_refused_primary_connection(
    rpc_servers: tuple[TestServer, list[str]],
) -> None:
    # Arrange
    server, attempts = rpc_servers
    client = PolygonClient(
        _closed_loopback_url(),
        fallback_rpc_url=str(server.make_url("/fallback")),
        max_retries=1,
    )

    # Act
    balance = await client.get_token_balance("0x" + "ab" * 20, "0x" + "cd" * 20)

    # Assert
    assert (balance, "/fallback" in attempts) == (Decimal(100), True)


async def test_token_balance_uses_fallback_after_primary_timeout(
    slow_rpc_server: tuple[TestServer, list[str]],
) -> None:
    # Arrange
    server, attempts = slow_rpc_server
    client = PolygonClient(
        str(server.make_url("/primary")),
        fallback_rpc_url=str(server.make_url("/fallback")),
        max_retries=1,
    )

    # Act
    balance = await client.get_token_balance("0x" + "ab" * 20, "0x" + "cd" * 20)

    # Assert
    assert (balance, attempts.count("/primary"), "/fallback" in attempts) == (
        Decimal(100),
        5,
        True,
    )


@pytest.mark.parametrize(
    ("rpc_servers", "primary_attempts"),
    [((401, 403), 1), ((503, 401), 5)],
    indirect=["rpc_servers"],
    ids=["rpc_servers0", "rpc_servers1"],
)
async def test_loopback_rejection_stops_further_fallback_calls(
    rpc_servers: tuple[TestServer, list[str]], primary_attempts: int
) -> None:
    # Arrange
    server, attempts = rpc_servers
    client = PolygonClient(
        str(server.make_url("/primary")), fallback_rpc_url=str(server.make_url("/fallback"))
    )

    # Act
    reachable = (await client.health_check(), await client.health_check())

    # Assert
    assert (reachable, attempts) == (
        (False, False),
        ["/primary"] * primary_attempts + ["/fallback"],
    )


@pytest.mark.parametrize(
    ("rpc_servers", "rejection"),
    [((401, None), 401), ((403, None), 403)],
    indirect=["rpc_servers"],
    ids=["rpc_servers0", "rpc_servers1"],
)
async def test_rejected_primary_is_logged_once_while_fallback_serves(
    rpc_servers: tuple[TestServer, list[str]], rejection: int, caplog: pytest.LogCaptureFixture
) -> None:
    # Arrange
    server, _ = rpc_servers
    client = PolygonClient(
        str(server.make_url("/primary").with_query(key="fixture-key")),
        fallback_rpc_url=str(server.make_url("/fallback")),
    )

    # Act
    await client.health_check()
    await client.health_check()

    # Assert
    assert [
        (record.levelno, record.message)
        for record in caplog.records
        if "POLYGON_RPC_URL authentication failed" in record.message
    ] == [
        (
            logging.ERROR,
            f"POLYGON_RPC_URL authentication failed (HTTP {rejection}); "
            "endpoint disabled until restart; wallet age unknown",
        )
    ]


@pytest.mark.parametrize(
    ("rpc_servers", "rejection"), [((401, None), 401), ((403, None), 403)], indirect=["rpc_servers"]
)
async def test_health_reports_rejected_primary_while_fallback_serves(
    rpc_servers: tuple[TestServer, list[str]],
    async_engine: AsyncEngine,
    fake_redis: FakeAsyncRedis,
    monkeypatch: pytest.MonkeyPatch,
    rejection: int,
) -> None:
    # Arrange
    server, _ = rpc_servers
    config = make_test_settings()
    config.polygon.rpc_url = str(server.make_url("/primary").with_query(key="fixture-key"))
    config.polygon.fallback_rpc_url = str(server.make_url("/fallback"))

    def redis_from_url(_url: str) -> FakeAsyncRedis:
        return fake_redis

    monkeypatch.setattr(Redis, "from_url", redis_from_url)
    pipeline = Pipeline(config, dry_run=True)
    built = await pipeline_components.build_components(
        config,
        dry_run=True,
        on_trade=pipeline.process_trade,
        on_ingestion_state=pipeline.on_ingestion_state,
    )
    if built.db_manager is None or built.funding_tracer is None:
        pytest.fail("The production builder did not install the database and Polygon tracer")
    built.db_manager.attach_async_engine(async_engine)
    pipeline.install_components(built)
    polygon = built.funding_tracer.polygon_client

    # Act
    nonce = await polygon.get_transaction_count("0x0000000000000000000000000000000000000001")
    async with served(pipeline.health_monitor) as session, session.get("/health") as response:
        body = await response.json()

    # Assert
    assert (nonce, body["last_error"]) == (
        137,
        f"POLYGON_RPC_URL authentication failed (HTTP {rejection})",
    )


@pytest.mark.parametrize(
    ("rpc_servers", "rejection"), [((401, None), 401), ((403, None), 403)], indirect=["rpc_servers"]
)
async def test_health_shows_metadata_failure_over_rejected_primary_until_recovery(
    rpc_servers: tuple[TestServer, list[str]],
    async_engine: AsyncEngine,
    fake_redis: FakeAsyncRedis,
    monkeypatch: pytest.MonkeyPatch,
    rejection: int,
) -> None:
    # Arrange
    server, _ = rpc_servers
    config = make_test_settings(persist_assessments=False)
    config.polygon.rpc_url = str(server.make_url("/primary").with_query(key="fixture-key"))
    config.polygon.fallback_rpc_url = str(server.make_url("/fallback"))
    clob_sdk = FakeBaseClobClient()

    def redis_from_url(_url: str) -> FakeAsyncRedis:
        return fake_redis

    def empty_gamma(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=[])

    monkeypatch.setattr(Redis, "from_url", redis_from_url)
    pipeline = Pipeline(config, dry_run=True)
    gamma_transport = httpx.MockTransport(empty_gamma)
    async with httpx.AsyncClient(base_url="http://gamma.invalid", transport=gamma_transport) as gm:
        built = await pipeline_components.build_components(
            config,
            dry_run=True,
            on_trade=pipeline.process_trade,
            on_ingestion_state=pipeline.on_ingestion_state,
            injections=pipeline_components.ClientInjections(
                clob=_fake_clob_client(clob_sdk),
                gamma=gm,
            ),
        )
        if built.db_manager is None or built.funding_tracer is None:
            pytest.fail("The production builder did not install the database and Polygon tracer")
        built.db_manager.attach_async_engine(async_engine)
        pipeline.install_components(built)
        polygon = built.funding_tracer.polygon_client

        # Act
        nonce = await polygon.get_transaction_count("0x0000000000000000000000000000000000000001")
        clob_sdk.markets_error = RuntimeError("listing unavailable")
        with suppress(MetadataSyncError, clob_client_module.RetryError):
            await built.metadata_sync.force_sync()
        async with served(pipeline.health_monitor) as session:
            async with session.get("/health") as response:
                during_metadata_failure = (await response.json())["last_error"]
            clob_sdk.markets_error = None
            await built.metadata_sync.force_sync()
            async with session.get("/health") as response:
                after_metadata_recovery = (await response.json())["last_error"]
        second_nonce = await polygon.get_transaction_count(
            "0x0000000000000000000000000000000000000002"
        )

    # Assert
    assert (nonce, second_nonce, during_metadata_failure, after_metadata_recovery) == (
        137,
        137,
        "Market metadata sync: All 1 attempts failed for get_markets_page",
        f"POLYGON_RPC_URL authentication failed (HTTP {rejection})",
    )


def _fake_clob_client(sdk: FakeBaseClobClient) -> clob_client_module.ClobClient:
    def build(_host: str) -> FakeBaseClobClient:
        return sdk

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(clob_client_module, "BaseClobClient", build)
        return clob_client_module.ClobClient(max_retries=0, requests_per_second=10_000)


_HEALTH_FAULT_ORDER: tuple[str, ...] = (
    "polygon_auth_disabled",
    "metadata_sync",
    "polygon_provider_auth",
    "processing_error",
)
_HEALTH_FAULT_PAIRS: tuple[tuple[str, str], ...] = tuple(
    itertools.combinations(_HEALTH_FAULT_ORDER, 2)
)


@dataclass
class _FaultHarness:
    pipeline: WiredPipeline
    clob: FakeBaseClobClient


async def _activate_polygon_auth_disabled(harness: _FaultHarness) -> str:
    await harness.pipeline.process_trade(make_sample_trade_event())
    return (
        "POLYGON_RPC_URL authentication failed (HTTP 401); "
        "wallet profiling disabled; wallet age unknown"
    )


async def _activate_metadata_sync(harness: _FaultHarness) -> str:
    sync = harness.pipeline.metadata_sync
    if sync is None:
        pytest.fail("The test pipeline did not install a metadata synchronizer")
    harness.clob.markets_error = RuntimeError("listing unavailable")
    with suppress(MetadataSyncError, clob_client_module.RetryError):
        await sync.force_sync()
    return "Market metadata sync: All 1 attempts failed for get_markets_page"


async def _activate_polygon_provider_auth(harness: _FaultHarness) -> str:
    await harness.pipeline.process_trade(make_sample_trade_event())
    return "POLYGON_RPC_URL authentication failed (HTTP 401)"


async def _activate_processing_error(harness: _FaultHarness) -> str:
    harness.pipeline.record_processing_error("recoverable trade error")
    return "recoverable trade error"


_FAULT_ACTIVATORS: dict[str, Callable[[_FaultHarness], Awaitable[str]]] = {
    "polygon_auth_disabled": _activate_polygon_auth_disabled,
    "metadata_sync": _activate_metadata_sync,
    "polygon_provider_auth": _activate_polygon_provider_auth,
    "processing_error": _activate_processing_error,
}


async def _build_fault_harness(
    fake_redis: FakeAsyncRedis, faults: tuple[str, str]
) -> _FaultHarness:
    config = make_test_settings(persist_assessments=False).model_copy(
        update={"health_host": "127.0.0.1", "health_port": 0}
    )
    fallback_eth: FakeEth | None = None
    if "polygon_provider_auth" in faults and "polygon_auth_disabled" not in faults:
        config.polygon.fallback_rpc_url = "https://fallback.example.invalid"
        fallback_eth = FakeEth()
    clob = FakeBaseClobClient()
    pipeline = await wire_pipeline(
        config,
        redis=fake_redis,
        eth=RejectingEth(401),
        fallback_eth=fallback_eth,
        clob=clob,
        clob_max_retries=0,
    )
    return _FaultHarness(pipeline=pipeline, clob=clob)


@pytest.mark.parametrize(("higher", "lower"), _HEALTH_FAULT_PAIRS)
@pytest.mark.parametrize("activate_higher_first", [False, True])
async def test_health_fault_order_prevents_lower_fault_hiding_higher(
    fake_redis: FakeAsyncRedis,
    higher: str,
    lower: str,
    activate_higher_first: bool,
) -> None:
    # Arrange
    harness = await _build_fault_harness(fake_redis, (higher, lower))
    order = (higher, lower) if activate_higher_first else (lower, higher)

    # Act
    await harness.pipeline.start()
    try:
        activated = {name: await _FAULT_ACTIVATORS[name](harness) for name in order}
        port = harness.pipeline.health_monitor.http_addresses[0][1]
        async with (
            ClientSession() as session,
            session.get(f"http://127.0.0.1:{port}/health") as resp,
        ):
            reported = (await resp.json())["last_error"]
    finally:
        await harness.pipeline.stop()

    # Assert
    assert reported == activated[higher]


@pytest.mark.parametrize("lower", [None, "polygon_provider_auth", "processing_error"])
async def test_recovered_metadata_fault_clears_and_reveals_remaining_fault(
    fake_redis: FakeAsyncRedis,
    lower: str | None,
) -> None:
    # Arrange
    pair = ("metadata_sync", lower or "metadata_sync")
    harness = await _build_fault_harness(fake_redis, pair)
    expected_after = await _FAULT_ACTIVATORS[lower](harness) if lower is not None else None
    expected_during = await _activate_metadata_sync(harness)
    sync = harness.pipeline.metadata_sync
    if sync is None:
        pytest.fail("The test pipeline did not install a metadata synchronizer")

    # Act
    async with served(harness.pipeline.health_monitor) as session:
        async with session.get("/health") as resp:
            during = (await resp.json())["last_error"]
        harness.clob.markets_error = None
        await sync.force_sync()
        async with session.get("/health") as resp:
            after = (await resp.json())["last_error"]

    # Assert
    assert (during, after) == (expected_during, expected_after)


@pytest.fixture
async def token_rpc_server(closed_providers: None) -> AsyncIterator[TestServer]:
    """Serve the given number of transient failures before returning a token balance of 100."""
    del closed_providers
    healthy = {"eth_getTransactionCount": "0x0", "eth_getBalance": "0x0", "eth_chainId": "0x89"}
    failures: dict[str, int] = {}

    async def serve(rpc: web.Request) -> web.Response:
        body = await rpc.json()
        result = healthy.get(body["method"])
        if result is None:
            remaining = failures.setdefault(rpc.path, int(rpc.match_info["failures"]))
            if remaining:
                failures[rpc.path] = remaining - 1
                return web.Response(status=503)
            result = f"0x{100:064x}"
        return web.json_response({"jsonrpc": "2.0", "id": body["id"], "result": result})

    app = web.Application()
    app.router.add_post("/{failures}", serve)
    server = TestServer(app)
    async with server:
        yield server


@pytest.mark.parametrize(
    ("failures", "reserve", "first_balance"),
    [(1, False, Decimal(100)), (4, False, Decimal(100)), (5, False, None), (6, True, Decimal(100))],
)
async def test_token_balance_retries_and_only_caches_observed_balance(
    token_rpc_server: TestServer,
    fake_redis: FakeAsyncRedis,
    failures: int,
    reserve: bool,
    first_balance: Decimal | None,
) -> None:
    # Arrange
    client = PolygonClient(
        str(token_rpc_server.make_url(f"/{failures}")),
        fallback_rpc_url=str(token_rpc_server.make_url("/0")) if reserve else None,
    )
    analyzer = WalletAnalyzer(client, redis=fake_redis)
    address = "0x" + "ab" * 20

    # Act
    first = await analyzer.analyze(address)
    second = await analyzer.analyze(address)

    # Assert
    assert (first.usdc_balance, second.usdc_balance) == (first_balance, Decimal(100))


class RejectingEth(FakeEth):
    """An RPC endpoint that rejects each request with a configured HTTP status."""

    def __init__(self, status: int) -> None:
        super().__init__()
        self.status = status
        self.attempts = 0

    async def get_transaction_count(self, account: str) -> int:
        _ = account
        self.attempts += 1
        raise _rejection(self.status)


def _rejection(status: int) -> ClientResponseError:
    url = URL("https://example.invalid/secret")
    request = RequestInfo(url, "POST", CIMultiDictProxy(CIMultiDict[str]()), url)
    return ClientResponseError(request, (), status=status)


class RejectingTokenEth(FakeEth):
    """Reject the token-balance request but allow other RPC operations."""

    def __init__(self, status: int = 403, *, fail_count: int = 0) -> None:
        super().__init__(fail_count=fail_count)
        self.status = status

    def contract(self, address: ChecksumAddress, **kwargs: object) -> object:
        del address, kwargs
        raise _rejection(self.status)


@pytest.mark.parametrize("rejects", ["primary", "fallback"])
async def test_token_balance_authentication_failure_uses_other_provider(rejects: str) -> None:
    # Arrange
    ready = FakeEth(token_balance=17, fail_count=1)
    rejected = RejectingTokenEth()
    primary, fallback = (rejected, ready) if rejects == "primary" else (ready, rejected)
    client = PolygonClient(
        "https://example.invalid",
        web3=FakeAsyncWeb3(primary),
        fallback_web3=FakeAsyncWeb3(fallback),
        max_retries=1,
    )
    if rejects == "fallback":
        await client.get_transaction_count("0x" + "ab" * 20)

    # Act
    result = await client.get_token_balance("0x" + "ab" * 20, "0x" + "cd" * 20)

    # Assert
    assert result == 17


@pytest.mark.parametrize("fallback_configured", [True, False])
async def test_all_token_providers_rejecting_reports_unknown_age(fallback_configured: bool) -> None:
    # Arrange
    client = PolygonClient(
        "https://example.invalid",
        web3=FakeAsyncWeb3(RejectingTokenEth()),
        fallback_web3=FakeAsyncWeb3(RejectingTokenEth()) if fallback_configured else None,
    )
    setting = "POLYGON_FALLBACK_RPC_URL" if fallback_configured else "POLYGON_RPC_URL"
    # Act / Assert
    with pytest.raises(
        RPCAuthenticationError,
        match=rf"{setting} authentication failed .*wallet age unknown",
    ):
        await client.get_token_balance("0x" + "ab" * 20, "0x" + "cd" * 20)


async def test_transient_wallet_rpc_failure_reports_unknown_age() -> None:
    # Arrange
    client = PolygonClient("https://example.invalid", web3=FakeAsyncWeb3(RejectingEth(503)))

    # Act / Assert
    with pytest.raises(RPCError, match="wallet age unknown"):
        await client.get_wallet_info("0x" + "ab" * 20)


async def test_selected_handle_skips_rejected_fallback() -> None:
    # Arrange
    primary = FakeAsyncWeb3(RejectingEth(503))
    client = PolygonClient(
        "https://example.invalid", web3=primary, fallback_web3=FakeAsyncWeb3(RejectingEth(401))
    )
    with pytest.raises(RPCError):
        await client.get_transaction_count("0x" + "ab" * 20)

    # Act
    selected = client.select_web3()

    # Assert
    assert selected is primary


@given(st.sampled_from([401, 403]))
@settings(max_examples=2, deadline=None)
async def test_authentication_failure_stops_subsequent_rpc_attempts(status: int) -> None:
    # Arrange
    eth = RejectingEth(status)
    client = PolygonClient("https://example.invalid/secret", web3=FakeAsyncWeb3(eth))

    # Act
    for _ in range(3):
        with pytest.raises(RPCError):
            await client.get_transaction_count("0x" + "ab" * 20)

    # Assert
    assert eth.attempts == 1


async def test_auth_failure_preserves_size_scoring(fake_redis: FakeAsyncRedis) -> None:
    # Arrange
    from tests.fakes.pipeline import make_test_settings, wire_pipeline
    from tests.integration._journey_harness import make_sample_trade_event, stamped_volume_market

    trade = make_sample_trade_event()
    eth = RejectingEth(401)
    pipeline = await wire_pipeline(
        make_test_settings(persist_assessments=False),
        redis=fake_redis,
        eth=eth,
        market=stamped_volume_market(trade),
        trace_funding=False,
    )

    # Act
    await pipeline.process_trade(trade)
    await pipeline.process_trade(trade)

    # Assert
    assert pipeline.stats.signals_generated == 2


async def test_auth_failure_is_visible_on_health(fake_redis: FakeAsyncRedis) -> None:
    # Arrange
    from tests.fakes.pipeline import make_test_settings, wire_pipeline
    from tests.integration._journey_harness import make_sample_trade_event

    pipeline = await wire_pipeline(
        make_test_settings(persist_assessments=False), redis=fake_redis, eth=RejectingEth(403)
    )
    await pipeline.process_trade(make_sample_trade_event())
    pipeline.stats.last_error = "another error"

    # Act
    async with served(pipeline.health_monitor) as session, session.get("/health") as response:
        body = await response.json()

    # Assert
    assert (
        body["last_error"]
        == "POLYGON_RPC_URL authentication failed (HTTP 403); wallet profiling disabled; "
        "wallet age unknown"
    )


async def test_auth_failure_is_logged_once(
    fake_redis: FakeAsyncRedis, caplog: pytest.LogCaptureFixture
) -> None:
    # Arrange
    from tests.fakes.pipeline import make_test_settings, wire_pipeline
    from tests.integration._journey_harness import make_sample_trade_event

    pipeline = await wire_pipeline(
        make_test_settings(persist_assessments=False), redis=fake_redis, eth=RejectingEth(401)
    )
    trade = make_sample_trade_event()

    # Act
    await pipeline.process_trade(trade)
    await pipeline.process_trade(trade)

    # Assert
    assert sum("POLYGON_RPC_URL authentication failed" in r.message for r in caplog.records) == 1


async def test_non_authentication_response_is_propagated() -> None:
    # Arrange
    eth = RejectingEth(500)
    client = PolygonClient("https://example.invalid", web3=FakeAsyncWeb3(eth))

    # Act / Assert
    with pytest.raises(ClientResponseError):
        await client.get_transaction_count("0x" + "ab" * 20)


async def test_token_failure_preserves_transport_error_when_fallback_was_rejected() -> None:
    # Arrange
    address = "0x" + "ab" * 20
    client = PolygonClient(
        "https://example.invalid",
        web3=FakeAsyncWeb3(RejectingTokenEth(503, fail_count=1)),
        fallback_web3=FakeAsyncWeb3(RejectingEth(401)),
        max_retries=1,
    )
    with suppress(RPCError):
        await client.get_transaction_count(address)

    # Act / Assert
    with pytest.raises(ClientResponseError, match="503"):
        await client.get_token_balance(address, "0x" + "cd" * 20)


async def test_token_balance_stays_disabled_after_authentication_failure() -> None:
    # Arrange
    eth = RejectingEth(401)
    client = PolygonClient("https://example.invalid", web3=FakeAsyncWeb3(eth))
    with pytest.raises(RPCError):
        await client.get_transaction_count("0x" + "ab" * 20)

    # Act / Assert
    with pytest.raises(RPCAuthenticationError):
        await client.get_token_balance("0x" + "ab" * 20, "0x" + "cd" * 20)


async def test_analyzer_propagates_token_authentication_failure() -> None:
    # Arrange
    from tests.profiler.test_analyzer import VALID_ADDRESS, FakePolygonClient

    analyzer = WalletAnalyzer(
        FakePolygonClient(raise_token_error=RPCAuthenticationError("rejected"))
    )

    # Act / Assert
    with pytest.raises(RPCAuthenticationError):
        await analyzer.analyze(VALID_ADDRESS)


class ConcurrentEth(FakeEth):
    """Hold the first RPC until a second RPC enters the provider."""

    def __init__(self) -> None:
        super().__init__()
        self.entered = 0
        self.both_entered = asyncio.Event()

    async def get_transaction_count(self, account: str) -> int:
        _ = account
        self.entered += 1
        if self.entered == 2:
            self.both_entered.set()
        await self.both_entered.wait()
        return 7


async def test_simultaneous_auth_failures_are_reported_once(
    fake_redis: FakeAsyncRedis, caplog: pytest.LogCaptureFixture
) -> None:
    # Arrange
    from tests.fakes.pipeline import make_test_settings, wire_pipeline
    from tests.integration._journey_harness import make_sample_trade_event

    class ConcurrentRejection(ConcurrentEth):
        async def get_transaction_count(self, account: str) -> int:
            await super().get_transaction_count(account)
            raise _rejection(401)

    pipeline = await wire_pipeline(
        make_test_settings(persist_assessments=False), redis=fake_redis, eth=ConcurrentRejection()
    )
    trade = make_sample_trade_event()

    # Act
    await asyncio.gather(pipeline.process_trade(trade), pipeline.process_trade(trade))

    # Assert
    assert sum("POLYGON_RPC_URL authentication failed" in r.message for r in caplog.records) == 1


async def test_concurrent_rpc_calls_are_not_serialized() -> None:
    # Arrange
    eth = ConcurrentEth()
    client = PolygonClient("https://example.invalid", web3=FakeAsyncWeb3(eth))
    address = "0x" + "ab" * 20

    # Act
    result = await asyncio.wait_for(
        asyncio.gather(
            client.get_transaction_count(address), client.get_transaction_count(address)
        ),
        timeout=1,
    )

    # Assert
    assert tuple(result) == (7, 7)
