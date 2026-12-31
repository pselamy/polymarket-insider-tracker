"""Offline Gamma pagination and retry regressions."""

import httpx
import pytest
from hypothesis import given
from hypothesis import strategies as st

from polymarket_insider_tracker.ingestor.gamma_client import GammaClient


def _market_rows(start: int) -> list[dict[str, str]]:
    return [{"conditionId": str(index)} for index in range(start, start + 100)]


def _keyset_response(params: httpx.QueryParams) -> httpx.Response:
    start = int(params.get("after_cursor", "0"))
    page: dict[str, object] = {"markets": _market_rows(start)}
    if start < 2400:
        page["next_cursor"] = str(start + 100)
    return httpx.Response(200, json=page)


def _offset_response(offset: int) -> httpx.Response:
    if offset > 2000:
        return httpx.Response(422, json={"error": "offset too large"})
    return httpx.Response(200, json=_market_rows(offset))


@pytest.mark.asyncio
async def test_keyset_reaches_beyond_offset_validation() -> None:
    # Arrange
    offsets: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        params = request.url.params
        if request.url.path == "/markets/keyset":
            return _keyset_response(params)
        offsets.append(params["offset"])
        return _offset_response(int(params["offset"]))

    async with httpx.AsyncClient(
        transport=httpx.MockTransport(handler), base_url="https://test.invalid"
    ) as http:
        client = GammaClient(http_client=http, page_concurrency=1, retry_base_delay_seconds=0)

        # Act
        crawl = await client.crawl_active_markets()

    # Assert
    assert (len(crawl.stats), crawl.pages_ok, crawl.pages_failed, crawl.truncated, offsets) == (
        2500,
        25,
        0,
        False,
        [],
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
        return httpx.Response(status if len(attempts) < 3 else 200, json={"markets": []})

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
        return httpx.Response(200, json={"markets": []})

    async with httpx.AsyncClient(
        transport=httpx.MockTransport(handler), base_url="https://test.invalid"
    ) as http:
        client = GammaClient(http_client=http, max_pages=1, retry_base_delay_seconds=0)
        # Act
        crawl = await client.crawl_active_markets()

    # Assert
    assert (len(attempts), crawl.pages_ok) == (2, 1)


@given(
    total=st.integers(min_value=1, max_value=8),
    budget=st.integers(min_value=1, max_value=8),
    token=st.text(alphabet="+=/&?%:a8分", min_size=1, max_size=12),
)
@pytest.mark.asyncio
async def test_keyset_uses_opaque_tokens_and_respects_the_page_budget(
    total: int, budget: int, token: str
) -> None:
    # Arrange
    tokens: list[str | None] = [None, *(f"{token}{index}" for index in range(1, total))]
    requests: list[tuple[str, dict[str, str]]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        params = dict(request.url.params)
        requests.append((request.url.path, params))
        index = tokens.index(params.get("after_cursor"))
        page: dict[str, object] = {"markets": [{"conditionId": str(index)}]}
        if index + 1 < total:
            page["next_cursor"] = tokens[index + 1]
        return httpx.Response(200, json=page)

    expected = [
        ("/markets/keyset", {"closed": "false", "limit": "1", **cursor_param})
        for cursor_param in [{}, *({"after_cursor": f"{token}{i}"} for i in range(1, total))]
    ][:budget]
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(handler), base_url="https://test.invalid"
    ) as http:
        client = GammaClient(http_client=http, page_limit=1, max_pages=budget)

        # Act
        crawl = await client.crawl_active_markets()

    # Assert
    assert (requests, crawl.truncated, list(crawl.stats)) == (
        expected,
        budget < total,
        [str(index) for index in range(min(budget, total))],
    )


@pytest.mark.parametrize(
    "payload",
    [{}, [], {"markets": {}}, *({"markets": [], "next_cursor": x} for x in (None, "", 42))],
)
@pytest.mark.asyncio
async def test_malformed_envelope_truncates_the_crawl(payload: object) -> None:
    # Arrange
    transport = httpx.MockTransport(lambda _: httpx.Response(200, json=payload))
    async with httpx.AsyncClient(transport=transport, base_url="https://test.invalid") as http:
        client = GammaClient(http_client=http)

        # Act
        crawl = await client.crawl_active_markets()

    # Assert
    assert (crawl.pages_ok, crawl.pages_failed, crawl.truncated) == (0, 1, True)
