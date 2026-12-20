"""Offline regression coverage for rejected Polygon credentials (issue #437)."""

import asyncio

import pytest
from aiohttp import ClientResponseError, RequestInfo
from fakeredis import FakeAsyncRedis
from hypothesis import given, settings
from hypothesis import strategies as st
from multidict import CIMultiDict, CIMultiDictProxy
from yarl import URL

from polymarket_insider_tracker.profiler.chain import (
    PolygonClient,
    RPCAuthenticationError,
    RPCError,
)
from tests.fakes.web3 import FakeAsyncWeb3, FakeEth


class RejectingEth(FakeEth):
    """An RPC endpoint that rejects each request with a configured HTTP status."""

    def __init__(self, status: int) -> None:
        super().__init__()
        self.status = status
        self.attempts = 0

    async def get_transaction_count(self, account: str) -> int:
        _ = account
        self.attempts += 1
        url = URL("https://example.invalid/secret")
        request = RequestInfo(url, "POST", CIMultiDictProxy(CIMultiDict[str]()), url)
        raise ClientResponseError(request, (), status=self.status)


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
    from tests.fakes.health_http import served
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
        == "POLYGON_RPC_URL authentication failed (HTTP 403); wallet profiling disabled"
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
    from polymarket_insider_tracker.profiler.analyzer import WalletAnalyzer
    from tests.profiler.test_analyzer import VALID_ADDRESS, FakePolygonClient

    analyzer = WalletAnalyzer(
        FakePolygonClient(raise_token_error=RPCAuthenticationError("rejected"))
    )

    # Act / Assert
    with pytest.raises(RPCAuthenticationError):
        await analyzer.analyze(VALID_ADDRESS)


async def test_simultaneous_auth_failures_are_reported_once(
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
    await asyncio.gather(pipeline.process_trade(trade), pipeline.process_trade(trade))

    # Assert
    assert sum("POLYGON_RPC_URL authentication failed" in r.message for r in caplog.records) == 1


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
