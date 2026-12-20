"""Offline regression coverage for rejected Polygon credentials (issue #437)."""

import pytest
from aiohttp import ClientResponseError, RequestInfo
from fakeredis import FakeAsyncRedis
from hypothesis import given, settings
from hypothesis import strategies as st
from multidict import CIMultiDict, CIMultiDictProxy
from web3.types import RPCEndpoint
from yarl import URL

from polymarket_insider_tracker.profiler.chain import (
    AuthenticationAwareProvider,
    PolygonClient,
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


class FailingHTTPProvider(AuthenticationAwareProvider):
    """Exercise the provider retry loop without a network connection."""

    def __init__(self, status: int) -> None:
        super().__init__("https://example.invalid")
        self.status = status
        self.attempts = 0
        self.exception_retry_configuration.backoff_factor = 0

    async def request(self) -> None:
        await self._make_request(RPCEndpoint("eth_getBalance"), b"{}")

    async def _post(self, request_data: bytes) -> bytes:
        _ = request_data
        self.attempts += 1
        url = URL("https://example.invalid")
        request = RequestInfo(url, "POST", CIMultiDictProxy(CIMultiDict[str]()), url)
        raise ClientResponseError(request, (), status=self.status)


@given(st.sampled_from([401, 403, 429, 500, 503]))
@settings(max_examples=5, deadline=None)
async def test_http_provider_retries_only_non_authentication_errors(status: int) -> None:
    # Arrange
    provider = FailingHTTPProvider(status)

    # Act
    with pytest.raises(ClientResponseError):
        await provider.request()

    # Assert
    assert provider.attempts == (1 if status in (401, 403) else 5)
