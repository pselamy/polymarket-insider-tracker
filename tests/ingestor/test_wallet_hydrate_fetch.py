"""Data API lifetime hydrate walk fixtures."""

from __future__ import annotations

from datetime import UTC, datetime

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
    assert result.payload["first_trade_ts"] is None
    assert result.payload["resolved_bets"] == 0
    assert result.payload["wins"] == 0
    assert result.payload["expected_wins"] == 0.0
    assert result.payload["closed_sort"] == "timestamp_asc"
    assert result.payload["source"] == "data_api_v2"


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
                    },
                    {
                        "last_event_at": _END - 5,
                        "avg_price": 0.6,
                        "realized_pnl": -0.2,
                    },
                    {
                        "last_event_at": _END + 5,
                        "avg_price": 0.9,
                        "realized_pnl": 3.0,
                    },
                ],
                "pagination": {"next_cursor": None, "has_more": False},
            }
        return {
            "data": [
                {"timestamp": 1764633600, "conditionId": "m2"},
                {"timestamp": 1764547200, "conditionId": "m1"},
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
    assert result.payload["resolved_bets"] == 2
    assert result.payload["wins"] == 1
    assert result.payload["expected_wins"] == pytest.approx(1.0)
