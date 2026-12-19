"""Offline tests of guarded CLOB reads and refusal accounting."""

import asyncio
import tempfile
from pathlib import Path

import httpx
import pytest
from hypothesis import given
from hypothesis import strategies as st
from scripts.e2e_smoke.clob import GuardedClob
from scripts.e2e_smoke.counters import Counters
from scripts.e2e_smoke.httpx_guard import Evidence, GuardedTransport
from scripts.e2e_smoke.policy import Budget, Refused
from scripts.e2e_smoke.receipt import request_summary

from polymarket_insider_tracker.ingestor.models import Market

FIXTURE: dict[str, object] = {"condition_id": "0xabc", "question": "Question?", "tokens": []}


def make_client(directory: Path, handler: httpx.MockTransport) -> httpx.AsyncClient:
    guard = GuardedTransport(
        Budget(), Evidence(directory), "https://polygon-rpc.com/", _test_transport=handler
    )
    return httpx.AsyncClient(transport=guard, follow_redirects=False)


@pytest.mark.asyncio
async def test_clob_refusals_are_counted(tmp_path: Path) -> None:
    # Arrange
    async with make_client(
        tmp_path / "e", httpx.MockTransport(lambda _: pytest.fail("send"))
    ) as client:
        clob = GuardedClob(client, asyncio.get_running_loop())
        # Act
        with pytest.raises(Refused):
            clob.get_orderbook("market")
        # Assert
        assert clob.refusals == 1


@pytest.mark.asyncio
async def test_clob_refusals_are_in_durable_counters(tmp_path: Path) -> None:
    # Arrange
    counters = Counters(tmp_path)
    async with make_client(
        tmp_path / "e", httpx.MockTransport(lambda _: pytest.fail("send"))
    ) as client:
        clob = GuardedClob(client, asyncio.get_running_loop())
        clob.on_refusal = lambda: counters.record("clob refusals")
        # Act
        with pytest.raises(Refused):
            clob.get_orderbook("market")
        # Assert
        assert Counters.summary(tmp_path)["clob refusals"] == 1


@pytest.mark.asyncio
async def test_market_matches_product_parser(tmp_path: Path) -> None:
    # Arrange
    async with make_client(
        tmp_path / "e", httpx.MockTransport(lambda _: httpx.Response(200, json=FIXTURE))
    ) as client:
        clob = GuardedClob(client, asyncio.get_running_loop())
        # Act
        market = await asyncio.to_thread(clob.get_market, "0xabc")
        # Assert
        assert market == Market.from_dict(FIXTURE)


@given(st.integers(min_value=1, max_value=8))
def test_pagination_stops_at_terminal_cursor(pages: int) -> None:
    # Arrange
    seen: list[str] = []

    def reply(request: httpx.Request) -> httpx.Response:
        seen.append(request.url.params["next_cursor"])
        cursor = "LTE=" if len(seen) == pages else str(len(seen))
        return httpx.Response(200, json={"data": [FIXTURE], "next_cursor": cursor})

    async def exercise(directory: Path) -> tuple[int, list[str]]:
        async with make_client(directory, httpx.MockTransport(reply)) as client:
            clob = GuardedClob(client, asyncio.get_running_loop())
            markets = await asyncio.to_thread(clob.get_markets)
            return len(markets), seen

    # Act
    with tempfile.TemporaryDirectory() as directory:
        result = asyncio.run(exercise(Path(directory) / "e"))
    # Assert
    assert result == (pages, ["MA==", *map(str, range(1, pages))])


@pytest.mark.asyncio
async def test_receipt_counts_clob_request(tmp_path: Path) -> None:
    # Arrange
    directory = tmp_path / "e"
    async with make_client(
        directory, httpx.MockTransport(lambda _: httpx.Response(200, json=FIXTURE))
    ) as client:
        clob = GuardedClob(client, asyncio.get_running_loop())
        # Act
        await asyncio.to_thread(clob.get_market, "0xabc")
    # Assert
    assert request_summary(directory)["clob"]["completed responses"] == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "method,args",
    [
        ("get_orderbook", ("x",)),
        ("get_orderbooks", (["x"],)),
        ("get_midpoint", ("x",)),
        ("get_price", ("x",)),
        ("health_check", ()),
        ("get_server_time", ()),
    ],
)
async def test_other_methods_refuse(tmp_path: Path, method: str, args: tuple[object, ...]) -> None:
    # Arrange
    async with make_client(
        tmp_path / "e", httpx.MockTransport(lambda _: pytest.fail("send"))
    ) as client:
        clob = GuardedClob(client, asyncio.get_running_loop())
        # Act / Assert
        with pytest.raises(Refused):
            getattr(clob, method)(*args)


@pytest.mark.parametrize(
    "method,url",
    [
        ("POST", "https://clob.polymarket.com/simplified-markets"),
        ("GET", "https://clob.polymarket.com/markets"),
        ("GET", "https://clob.polymarket.com/markets/id/extra"),
        ("GET", "https://clob.polymarket.com/orders"),
    ],
)
def test_clob_policy_refuses_other_paths(method: str, url: str) -> None:
    # Arrange
    from scripts.e2e_smoke.policy import destination

    # Act / Assert
    with pytest.raises(Refused):
        destination(method, url, "https://polygon-rpc.com/")
