"""Offline Gamma pagination and retry regressions."""

import httpx
import pytest
from hypothesis import given
from hypothesis import strategies as st

from polymarket_insider_tracker.ingestor.gamma_client import GammaClient


@pytest.mark.asyncio
async def test_offset_validation_stops_crawl_without_retry() -> None:
    # Arrange
    offsets: list[int] = []

    def handler(request: httpx.Request) -> httpx.Response:
        offset = int(request.url.params["offset"])
        offsets.append(offset)
        if offset > 2000:
            return httpx.Response(
                422, json={"type": "validation error", "error": "offset too large"}
            )
        return httpx.Response(200, json=[{"conditionId": str(offset)}])

    async with httpx.AsyncClient(
        transport=httpx.MockTransport(handler), base_url="https://test.invalid"
    ) as http:
        client = GammaClient(
            http_client=http, max_pages=30, page_concurrency=1, retry_base_delay_seconds=0
        )
        # Act
        crawl = await client.crawl_active_markets()

    # Assert
    assert (offsets, crawl.pages_ok, crawl.pages_failed, crawl.truncated, len(crawl.stats)) == (
        list(range(0, 2200, 100)),
        21,
        1,
        True,
        21,
    )


@given(st.integers(min_value=400, max_value=499).filter(lambda status: status != 429))
@pytest.mark.asyncio
async def test_non_rate_limit_client_errors_are_not_retried(status: int) -> None:
    # Arrange
    attempts: list[int] = []

    def handler(_request: httpx.Request) -> httpx.Response:
        attempts.append(status)
        return httpx.Response(status)

    async with httpx.AsyncClient(
        transport=httpx.MockTransport(handler), base_url="https://test.invalid"
    ) as http:
        client = GammaClient(
            http_client=http, max_pages=1, max_retries=3, retry_base_delay_seconds=0
        )
        # Act
        await client.crawl_active_markets()

    # Assert
    assert attempts == [status]


@pytest.mark.parametrize("status", [302, 429, 503])
@pytest.mark.asyncio
async def test_transient_statuses_are_retried(status: int) -> None:
    # Arrange
    attempts: list[int] = []

    def handler(_request: httpx.Request) -> httpx.Response:
        attempts.append(status)
        return httpx.Response(status if len(attempts) < 3 else 200, json=[])

    async with httpx.AsyncClient(
        transport=httpx.MockTransport(handler), base_url="https://test.invalid"
    ) as http:
        client = GammaClient(
            http_client=http, max_pages=1, max_retries=3, retry_base_delay_seconds=0
        )
        # Act
        crawl = await client.crawl_active_markets()

    # Assert
    assert (len(attempts), crawl.pages_ok) == (3, 1)


@pytest.mark.asyncio
async def test_transport_error_is_retried() -> None:
    # Arrange
    attempts: list[int] = []

    def handler(request: httpx.Request) -> httpx.Response:
        attempts.append(1)
        if len(attempts) == 1:
            raise httpx.ConnectError("connection failed", request=request)
        return httpx.Response(200, json=[])

    async with httpx.AsyncClient(
        transport=httpx.MockTransport(handler), base_url="https://test.invalid"
    ) as http:
        client = GammaClient(http_client=http, max_pages=1, retry_base_delay_seconds=0)
        # Act
        crawl = await client.crawl_active_markets()

    # Assert
    assert (len(attempts), crawl.pages_ok) == (2, 1)
