"""Data API lifetime hydrate walk fixtures."""

from __future__ import annotations

from datetime import UTC, datetime

import httpx
import pytest

from polymarket_insider_tracker.ingestor.archive.wallet_hydrate_fetch import (
    walk_lifetime_hydrate,
)

_TRADE_TS = datetime(2026, 12, 1, tzinfo=UTC)
_END = int(_TRADE_TS.timestamp())


def _empty_closed() -> object:
    return {"data": [], "pagination": {"next_cursor": None, "has_more": False}}


@pytest.mark.asyncio
async def test_walk_hit_empty_sets_first_trade() -> None:
    async def fetch(path: str, _params: dict[str, str]) -> object:
        if path.endswith("/user-stats"):
            return {"data": {"trades": 0, "join_date": None}}
        if path.endswith("/positions"):
            return _empty_closed()
        return {"data": [], "pagination": {"next_cursor": None, "has_more": False}}

    result = await walk_lifetime_hydrate(
        proxy_wallet="0xabc",
        trade_ts=_TRADE_TS,
        page_budget=5,
        fetch_json=fetch,
    )
    assert result.status == "hit"
    assert result.lifetime_is_first_trade is True
    assert result.payload["trade_count"] == 0
    assert result.payload["market_count"] == 0
    assert result.payload["first_trade_ts"] == _END
    assert result.payload["resolved_bets"] == 0
    assert result.payload["wins"] == 0
    assert result.payload["expected_wins"] == 0.0
    assert result.payload["closed_sort"] == "timestamp_asc"
    assert result.payload["source"] == "data_api_v2"


@pytest.mark.asyncio
async def test_walk_retries_one_connect_error() -> None:
    calls = {"n": 0}

    async def fetch(path: str, _params: dict[str, str]) -> object:
        calls["n"] += 1
        if calls["n"] == 1:
            raise httpx.ConnectError("temporary")
        if path.endswith("/user-stats"):
            return {"data": {"trades": 0, "join_date": None}}
        if path.endswith("/positions"):
            return _empty_closed()
        return {"data": [], "pagination": {"next_cursor": None, "has_more": False}}

    result = await walk_lifetime_hydrate(
        proxy_wallet="0xabc",
        trade_ts=_TRADE_TS,
        page_budget=5,
        fetch_json=fetch,
    )
    assert result.status == "hit"
    assert "error" not in result.payload
    assert result.payload["first_trade_ts"] == _END


@pytest.mark.asyncio
async def test_walk_failed_when_connect_error_repeats() -> None:
    async def fetch(_path: str, _params: dict[str, str]) -> object:
        raise httpx.ConnectError("down")

    result = await walk_lifetime_hydrate(
        proxy_wallet="0xabc",
        trade_ts=_TRADE_TS,
        page_budget=5,
        fetch_json=fetch,
    )
    assert result.status == "failed"
    assert result.payload["error"] == "ConnectError"


@pytest.mark.asyncio
async def test_walk_miss_when_user_stats_null() -> None:
    async def fetch(_path: str, _params: dict[str, str]) -> object:
        return {"data": None}

    result = await walk_lifetime_hydrate(
        proxy_wallet="0xabc",
        trade_ts=_TRADE_TS,
        page_budget=5,
        fetch_json=fetch,
    )
    assert result.status == "miss"
    assert result.lifetime_is_first_trade is None


def test_page_budget_escalates_when_stats_trades_exceed_standard() -> None:
    from polymarket_insider_tracker.ingestor.archive.wallet_hydrate_fetch import (
        _page_budget_for_stats,
    )

    assert _page_budget_for_stats(page_budget=5, page_budget_heavy=20, stats={"trades": 100}) == 5
    # 4 trade pages * 100 = 400 capacity after user-stats
    assert _page_budget_for_stats(page_budget=5, page_budget_heavy=20, stats={"trades": 401}) == 20
    assert (
        _page_budget_for_stats(page_budget=5, page_budget_heavy=None, stats={"trades": 10_000}) == 5
    )


@pytest.mark.asyncio
async def test_walk_escalates_to_heavy_budget_from_user_stats() -> None:
    calls = {"trades": 0}

    async def fetch(path: str, _params: dict[str, str]) -> object:
        if path.endswith("/user-stats"):
            return {"data": {"trades": 10_000}}
        if path.endswith("/positions"):
            return _empty_closed()
        calls["trades"] += 1
        # Finish after enough pages that only heavy budget can complete.
        has_more = calls["trades"] < 8
        return {
            "data": [{"id": f"t{calls['trades']}", "timestamp": 1764547200, "conditionId": "c1"}],
            "pagination": {
                "next_cursor": f"c{calls['trades']}" if has_more else None,
                "has_more": has_more,
            },
        }

    result = await walk_lifetime_hydrate(
        proxy_wallet="0xabc",
        trade_ts=_TRADE_TS,
        page_budget=3,
        page_budget_heavy=12,
        fetch_json=fetch,
    )
    assert result.status == "hit"
    assert result.payload["truncated"] is False
    assert calls["trades"] == 8


@pytest.mark.asyncio
async def test_walk_partial_when_page_budget_binds() -> None:
    async def fetch(path: str, _params: dict[str, str]) -> object:
        if path.endswith("/user-stats"):
            return {"data": {"trades": 2}}
        if path.endswith("/positions"):
            return _empty_closed()
        return {
            "data": [{"id": "t1", "timestamp": 1764547200, "conditionId": "c1"}],
            "pagination": {"next_cursor": "c1", "has_more": True},
        }

    result = await walk_lifetime_hydrate(
        proxy_wallet="0xabc",
        trade_ts=_TRADE_TS,
        page_budget=2,
        fetch_json=fetch,
    )
    assert result.status == "partial"
    assert result.lifetime_is_first_trade is None
    assert result.payload["truncated"] is True
    assert result.payload["market_count"] == 1
    assert result.payload["first_trade_ts"] == 1764547200
    assert result.payload["expected_wins"] is None


@pytest.mark.asyncio
async def test_walk_hit_tracks_trades_and_closed_positions() -> None:
    async def fetch(path: str, _params: dict[str, str]) -> object:
        if path.endswith("/user-stats"):
            return {"data": {"trades": 2}}
        if path.endswith("/positions"):
            return {
                "data": [
                    {
                        "last_event_at": _END - 10,
                        "avg_price": 0.4,
                        "realized_pnl": 1.2,
                        "size": 10.0,
                    },
                    {
                        "last_event_at": _END - 5,
                        "avg_price": 0.6,
                        "realized_pnl": -0.2,
                        "size": 5.0,
                    },
                    {
                        "last_event_at": _END + 5,
                        "avg_price": 0.9,
                        "realized_pnl": 3.0,
                        "size": 1.0,
                    },
                ],
                "pagination": {"next_cursor": None, "has_more": False},
            }
        return {
            "data": [
                {"timestamp": 1764633600, "conditionId": "m2", "size": 4.0, "price": 0.5},
                {"timestamp": 1764547200, "conditionId": "m1", "size": 2.0, "price": 0.5},
            ],
            "pagination": {"next_cursor": None, "has_more": False},
        }

    result = await walk_lifetime_hydrate(
        proxy_wallet="0xabc",
        trade_ts=_TRADE_TS,
        page_budget=5,
        fetch_json=fetch,
    )
    assert result.status == "hit"
    assert result.lifetime_is_first_trade is False
    assert result.payload["trade_count"] == 2
    assert result.payload["market_count"] == 2
    assert result.payload["first_trade_ts"] == 1764547200
    assert result.payload["last_trade_ts"] == 1764633600
    assert result.payload["lifetime_volume_usdc"] == pytest.approx(3.0)
    assert result.payload["resolved_bets"] == 2
    assert result.payload["wins"] == 1
    assert result.payload["expected_wins"] == pytest.approx(1.0)
    assert result.payload["realized_pnl_sum"] == pytest.approx(1.0)
    assert result.payload["cost_basis_sum"] == pytest.approx(7.0)
