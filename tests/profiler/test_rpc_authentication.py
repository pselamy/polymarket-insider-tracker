"""Offline regression coverage for rejected Polygon credentials (issue #437)."""

import asyncio
import logging
from collections.abc import AsyncIterator
from contextlib import suppress
from decimal import Decimal

import pytest
from aiohttp import ClientResponseError, RequestInfo, web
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
from polymarket_insider_tracker.pipeline import Pipeline
from polymarket_insider_tracker.profiler import chain
from polymarket_insider_tracker.profiler.analyzer import WalletAnalyzer
from polymarket_insider_tracker.profiler.chain import (
    PolygonClient,
    RPCAuthenticationError,
    RPCError,
)
from tests.fakes import make_test_settings
from tests.fakes.health_http import served
from tests.fakes.web3 import FakeAsyncWeb3, FakeEth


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
        return web.json_response({"jsonrpc": "2.0", "id": body["id"], "result": "0x89"})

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
    [((401, None), 1), ((403, None), 1), ((503, None), 5)],
    indirect=["rpc_servers"],
    ids=["rpc_servers0", "rpc_servers1", "rpc_servers2"],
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
    await polygon.get_transaction_count("0x0000000000000000000000000000000000000001")
    async with served(pipeline.health_monitor) as session, session.get("/health") as response:
        body = await response.json()

    # Assert
    assert body["last_error"] == f"POLYGON_RPC_URL authentication failed (HTTP {rejection})"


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
