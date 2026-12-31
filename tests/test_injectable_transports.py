"""Offline coverage for caller-owned request paths."""

import asyncio
from typing import cast

import httpx
from aiohttp import ClientConnectionError, ClientSession
from hypothesis import given, settings
from hypothesis import strategies as st
from web3 import AsyncHTTPProvider, AsyncWeb3
from web3.providers.rpc.utils import ExceptionRetryConfiguration

from polymarket_insider_tracker.ingestor.clob_client import ClobClient
from polymarket_insider_tracker.ingestor.gamma_client import GammaClient
from polymarket_insider_tracker.ingestor.models import TradeEvent
from polymarket_insider_tracker.ingestor.trade_poller import IngestionState, TradePoller
from polymarket_insider_tracker.pipeline_components import ClientInjections, build_components
from polymarket_insider_tracker.profiler.chain import PolygonClient
from polymarket_insider_tracker.profiler.funding import FundingTracer
from tests.fakes.pipeline import make_test_settings
from tests.fakes.web3 import FakeAsyncWeb3, FakeEth


async def _ignore_trade(_trade: TradeEvent) -> None:
    pass


def _ignore_state(_state: IngestionState) -> None:
    pass


@given(failures=st.integers(min_value=0, max_value=2))
@settings(max_examples=3, deadline=None)
async def test_gamma_retries_use_the_injected_client(failures: int) -> None:
    # Arrange
    requests: list[httpx.Request] = []

    def respond(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(503 if len(requests) <= failures else 200, json={"markets": []})

    async with httpx.AsyncClient(
        base_url="https://gamma.invalid", transport=httpx.MockTransport(respond)
    ) as http_client:
        gamma = GammaClient(
            http_client=http_client, max_retries=3, retry_base_delay_seconds=0, max_pages=1
        )

        # Act
        await gamma.crawl_active_markets()

    # Assert
    assert len(requests) == failures + 1


async def test_gamma_does_not_close_the_injected_client() -> None:
    # Arrange
    http_client = httpx.AsyncClient(
        base_url="https://gamma.invalid",
        transport=httpx.MockTransport(lambda _: httpx.Response(200, json={"markets": []})),
    )
    gamma = GammaClient(http_client=http_client)

    # Act
    await gamma.crawl_active_markets()
    closed = http_client.is_closed
    await http_client.aclose()

    # Assert
    assert not closed


class _Response:
    def __init__(self, response: httpx.Response) -> None:
        self.response = response

    def raise_for_status(self) -> None:
        self.response.raise_for_status()

    async def read(self) -> bytes:
        return self.response.content


class _Session:
    def __init__(self) -> None:
        self.closed = False
        self._loop = asyncio.get_running_loop()
        self.requests: list[str] = []
        self.http = httpx.AsyncClient(
            transport=httpx.MockTransport(self.respond), follow_redirects=True
        )

    def respond(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(str(request.url))
        if len(self.requests) == 1:
            raise ClientConnectionError("offline retry")
        if request.url.path != "/redirected":
            return httpx.Response(307, headers={"Location": "/redirected"})
        return httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "result": "0x2"})

    async def post(self, url: str, **_kwargs: object) -> _Response:
        return _Response(await self.http.post(url))

    async def close(self) -> None:
        self.closed = True
        await self.http.aclose()


async def test_polygon_provider_retries_use_the_injected_session() -> None:
    # Arrange
    session = _Session()
    provider = AsyncHTTPProvider(
        "https://rpc.invalid",
        exception_retry_configuration=ExceptionRetryConfiguration(
            errors=(ClientConnectionError,), retries=2, backoff_factor=0
        ),
    )
    await provider.cache_async_session(cast(ClientSession, session))
    polygon = PolygonClient("https://unused.invalid", web3=AsyncWeb3(provider))

    # Act
    await polygon.get_transaction_count("0x0000000000000000000000000000000000000001")
    await provider.disconnect()

    # Assert
    assert session.requests[:3] == [
        "https://rpc.invalid",
        "https://rpc.invalid",
        "https://rpc.invalid/redirected",
    ]


async def test_builder_passes_injected_components() -> None:
    # Arrange
    http = httpx.AsyncClient(transport=httpx.MockTransport(lambda _: httpx.Response(200, json=[])))
    polygon = FakeAsyncWeb3(FakeEth())
    fallback = FakeAsyncWeb3(FakeEth())
    clob = ClobClient()
    injected = ClientInjections(
        trades=http, gamma=http, polygon=polygon, polygon_fallback=fallback, clob=clob
    )

    # Act
    built = await build_components(
        make_test_settings(),
        dry_run=True,
        on_trade=_ignore_trade,
        on_ingestion_state=_ignore_state,
        injections=injected,
    )
    poller = cast(TradePoller, built.trade_poller)
    tracer = cast(FundingTracer, built.funding_tracer)
    metadata: dict[str, object] = vars(built.metadata_sync)
    refresh: dict[str, object] = vars(metadata["_gamma_refresh"])
    gamma: dict[str, object] = vars(refresh["_gamma"])
    rpc: dict[str, object] = vars(tracer.polygon_client)
    observed: tuple[object, ...] = (
        vars(poller)["_http"],
        gamma["_http_client"],
        rpc["_w3"],
        rpc["_w3_fallback"],
        metadata["_clob"],
    )
    await built.redis.aclose()
    if built.db_manager is not None:
        await built.db_manager.dispose_async()
    await http.aclose()

    # Assert
    assert observed == (http, http, polygon, fallback, clob)
