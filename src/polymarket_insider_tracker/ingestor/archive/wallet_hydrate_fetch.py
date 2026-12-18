"""Budgeted Data API lifetime hydrate walk (injectable transport)."""

from __future__ import annotations

import time
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Any

import httpx

from polymarket_insider_tracker.endpoints import OFFICIAL_V2_TRADES_URL
from polymarket_insider_tracker.ingestor.v2_page import V2PageRequest, parse_v2_page

__all__ = [
    "DATA_API_V2_BASE",
    "HYDRATE_PAGE_LIMIT",
    "HydrateWalkResult",
    "HydrateJsonFetcher",
    "build_http_hydrate_fetcher",
    "stats_trades_hint",
    "walk_lifetime_hydrate",
]

DATA_API_V2_BASE = OFFICIAL_V2_TRADES_URL.rsplit("/trades", 1)[0]
_PAGE_LIMIT = 100
HYDRATE_PAGE_LIMIT = _PAGE_LIMIT

HydrateJsonFetcher = Callable[[str, Mapping[str, str]], Awaitable[object]]


@dataclass(frozen=True)
class HydrateWalkResult:
    status: str
    lifetime_is_first_trade: bool | None
    payload: dict[str, Any]
    event_horizon_at: datetime | None
    pages_used: int


async def walk_lifetime_hydrate(
    *,
    proxy_wallet: str,
    trade_ts: datetime,
    page_budget: int,
    fetch_json: HydrateJsonFetcher,
    page_budget_heavy: int | None = None,
) -> HydrateWalkResult:
    """Walk user-stats + user trades with ``end`` at trade_ts under a page budget.

    When ``page_budget_heavy`` is set and user-stats ``trades`` exceeds what the
    standard budget can finish, escalate to the heavy page cap (T047 selective).
    """
    if page_budget < 1 and not (page_budget_heavy and page_budget_heavy > 0):
        return _result("skipped_budget", None, {"source": "data_api_v2", "truncated": True}, 0)
    return await _walk_with_transport_retry(
        proxy_wallet=proxy_wallet,
        trade_ts=trade_ts,
        page_budget=max(0, page_budget),
        page_budget_heavy=page_budget_heavy,
        fetch_json=fetch_json,
    )


def stats_trades_hint(stats: Mapping[str, Any] | None) -> int | None:
    """Best-effort lifetime trade count from Data API user-stats."""
    if stats is None:
        return None
    raw = stats.get("trades")
    if isinstance(raw, bool) or not isinstance(raw, (int, float)):
        return None
    return int(raw)


def _page_budget_for_stats(
    *, page_budget: int, page_budget_heavy: int | None, stats: Mapping[str, Any]
) -> int:
    """Escalate to heavy pages when user-stats trades cannot fit the standard cap."""
    if page_budget_heavy is None or page_budget_heavy <= page_budget:
        return page_budget
    hint = stats_trades_hint(stats)
    if hint is None:
        return page_budget
    # One page is spent on user-stats before the trades walk.
    standard_trade_capacity = max(0, page_budget - 1) * _PAGE_LIMIT
    if hint > standard_trade_capacity:
        return page_budget_heavy
    return page_budget


async def _walk_with_transport_retry(
    *,
    proxy_wallet: str,
    trade_ts: datetime,
    page_budget: int,
    page_budget_heavy: int | None,
    fetch_json: HydrateJsonFetcher,
) -> HydrateWalkResult:
    try:
        return await _walk_body(
            proxy_wallet=proxy_wallet,
            trade_ts=trade_ts,
            page_budget=page_budget,
            page_budget_heavy=page_budget_heavy,
            fetch_json=fetch_json,
        )
    except httpx.HTTPError:
        return await _retry_walk_once(
            proxy_wallet=proxy_wallet,
            trade_ts=trade_ts,
            page_budget=page_budget,
            page_budget_heavy=page_budget_heavy,
            fetch_json=fetch_json,
        )
    except (ValueError, TypeError, KeyError) as exc:
        return _failed_walk(exc)


async def _retry_walk_once(
    *,
    proxy_wallet: str,
    trade_ts: datetime,
    page_budget: int,
    page_budget_heavy: int | None,
    fetch_json: HydrateJsonFetcher,
) -> HydrateWalkResult:
    try:
        return await _walk_body(
            proxy_wallet=proxy_wallet,
            trade_ts=trade_ts,
            page_budget=page_budget,
            page_budget_heavy=page_budget_heavy,
            fetch_json=fetch_json,
        )
    except (httpx.HTTPError, ValueError, TypeError, KeyError) as exc:
        return _failed_walk(exc)


def _first_trade_clock(
    walk: _TradeWalkStats, trade_ts: datetime, *, status: str, empty: bool
) -> int | None:
    """Prior trades keep their earliest timestamp; a complete empty walk uses this trade."""
    if status == "hit" and empty:
        return int(trade_ts.timestamp())
    return walk.first_trade_ts


def _failed_walk(exc: Exception) -> HydrateWalkResult:
    return _result(
        "failed",
        None,
        {"source": "data_api_v2", "error": type(exc).__name__},
        0,
    )


async def _walk_body(
    *,
    proxy_wallet: str,
    trade_ts: datetime,
    page_budget: int,
    page_budget_heavy: int | None,
    fetch_json: HydrateJsonFetcher,
) -> HydrateWalkResult:
    end_epoch = int(trade_ts.timestamp())
    stats_body = await fetch_json(f"{DATA_API_V2_BASE}/user-stats", {"user": proxy_wallet})
    pages = 1
    stats = _user_stats_payload(stats_body)
    if stats is None:
        return _result(
            "miss",
            None,
            {"source": "data_api_v2", "user_stats": None, "trade_count": 0},
            pages,
        )
    budget = _page_budget_for_stats(
        page_budget=page_budget, page_budget_heavy=page_budget_heavy, stats=stats
    )
    if budget < 1:
        return _result("skipped_budget", None, {"source": "data_api_v2", "truncated": True}, 0)
    walk = await _walk_trades(
        proxy_wallet=proxy_wallet,
        end_epoch=end_epoch,
        page_budget=budget,
        pages_used=pages,
        fetch_json=fetch_json,
    )
    closed = await _walk_closed_positions(
        proxy_wallet=proxy_wallet,
        end_epoch=end_epoch,
        page_budget=budget,
        pages_used=walk.pages,
        fetch_json=fetch_json,
    )
    return _completed_walk(stats, walk, closed, trade_ts)


@dataclass(frozen=True)
class _TradeWalkStats:
    trade_count: int
    market_count: int
    first_trade_ts: int | None
    last_trade_ts: int | None
    volume_usdc: float | None
    truncated: bool
    pages: int


@dataclass(frozen=True)
class _ClosedWalkStats:
    resolved_bets: int
    wins: int
    expected_wins: float | None
    realized_pnl_sum: float | None
    cost_basis_sum: float | None
    truncated: bool
    pages: int


def _completed_walk(
    stats: dict[str, Any],
    walk: _TradeWalkStats,
    closed: _ClosedWalkStats,
    trade_ts: datetime,
) -> HydrateWalkResult:
    truncated = walk.truncated or closed.truncated
    status = "partial" if truncated else "hit"
    empty = walk.trade_count == 0 and not truncated
    first = empty if status == "hit" else None
    first_ts = _first_trade_clock(walk, trade_ts, status=status, empty=empty)
    return _result(
        status,
        first,
        {
            "source": "data_api_v2",
            "user_stats": stats,
            "trade_count": walk.trade_count,
            "market_count": walk.market_count,
            "first_trade_ts": first_ts,
            "last_trade_ts": walk.last_trade_ts,
            "lifetime_volume_usdc": walk.volume_usdc,
            "resolved_bets": closed.resolved_bets,
            "wins": closed.wins,
            "expected_wins": closed.expected_wins,
            "realized_pnl_sum": closed.realized_pnl_sum,
            "cost_basis_sum": closed.cost_basis_sum,
            "closed_sort": "timestamp_asc",
            "truncated": truncated,
        },
        closed.pages,
        horizon=trade_ts if status == "hit" else None,
    )


async def _walk_trades(
    *,
    proxy_wallet: str,
    end_epoch: int,
    page_budget: int,
    pages_used: int,
    fetch_json: HydrateJsonFetcher,
) -> _TradeWalkStats:
    cursor: str | None = None
    acc = _TradeWalkAccumulator()
    pages = pages_used
    prior_end = max(1, end_epoch - 1)
    while pages < page_budget:
        request = V2PageRequest(
            taker_only=False,
            start=1,
            end=prior_end,
            cursor=cursor,
        )
        params = {"user": proxy_wallet, **request.params()}
        body = await fetch_json(f"{DATA_API_V2_BASE}/trades", params)
        pages += 1
        page = parse_v2_page(request, body, received_at=time.time())
        acc.add_rows(page.rows)
        if not page.pagination.has_more:
            return acc.to_stats(truncated=False, pages=pages)
        cursor = page.pagination.next_cursor
    return acc.to_stats(truncated=True, pages=pages)


async def _walk_closed_positions(
    *,
    proxy_wallet: str,
    end_epoch: int,
    page_budget: int,
    pages_used: int,
    fetch_json: HydrateJsonFetcher,
) -> _ClosedWalkStats:
    if pages_used >= page_budget:
        return _ClosedWalkStats(0, 0, None, None, None, True, pages_used)
    tally = _ClosedTally()
    cursor: str | None = None
    pages = pages_used
    while pages < page_budget:
        page, pages = await _fetch_closed_page(
            proxy_wallet=proxy_wallet,
            end_epoch=end_epoch,
            cursor=cursor,
            pages=pages,
            fetch_json=fetch_json,
        )
        tally.add_rows(page.rows, end_epoch=end_epoch)
        if not page.pagination.has_more:
            return tally.to_stats(truncated=False, pages=pages)
        cursor = page.pagination.next_cursor
    return tally.to_stats(truncated=True, pages=pages)


async def _fetch_closed_page(
    *,
    proxy_wallet: str,
    end_epoch: int,
    cursor: str | None,
    pages: int,
    fetch_json: HydrateJsonFetcher,
) -> tuple[object, int]:
    params = _closed_params(proxy_wallet, end_epoch=end_epoch, cursor=cursor)
    body = await fetch_json(f"{DATA_API_V2_BASE}/positions", params)
    request = V2PageRequest(taker_only=False, start=1, end=end_epoch, cursor=cursor)
    page = parse_v2_page(request, body, received_at=time.time())
    return page, pages + 1


@dataclass
class _ClosedTally:
    resolved: int = 0
    wins: int = 0
    expected: float = 0.0
    prices_complete: bool = True
    pnl_sum: float = 0.0
    pnl_complete: bool = True
    cost_sum: float = 0.0
    cost_complete: bool = True

    def add_rows(self, rows: tuple[object, ...], *, end_epoch: int) -> None:
        for row in rows:
            self._add_row(row, end_epoch=end_epoch)

    def _add_row(self, row: object, *, end_epoch: int) -> None:
        outcome = _closed_row_outcome(row, end_epoch=end_epoch)
        if outcome is None:
            return
        self.resolved += 1
        self.wins += int(outcome.won)
        self._add_price(outcome.avg_price)
        self._add_pnl(outcome.realized_pnl)
        self._add_cost(outcome.cost_basis)

    def _add_price(self, avg_price: float | None) -> None:
        if avg_price is None:
            self.prices_complete = False
            return
        self.expected += avg_price

    def _add_pnl(self, pnl: float | None) -> None:
        if pnl is None:
            self.pnl_complete = False
            return
        self.pnl_sum += pnl

    def _add_cost(self, cost: float | None) -> None:
        if cost is None or cost <= 0:
            self.cost_complete = False
            return
        self.cost_sum += cost

    def to_stats(self, *, truncated: bool, pages: int) -> _ClosedWalkStats:
        expected = self.expected if self.prices_complete else None
        pnl = self.pnl_sum if self.pnl_complete else None
        cost = self.cost_sum if self.cost_complete else None
        return _ClosedWalkStats(self.resolved, self.wins, expected, pnl, cost, truncated, pages)


@dataclass
class _TradeWalkAccumulator:
    trade_count: int = 0
    markets: set[str] | None = None
    first_ts: int | None = None
    last_ts: int | None = None
    volume: float = 0.0
    volume_complete: bool = True

    def __post_init__(self) -> None:
        if self.markets is None:
            self.markets = set()

    def add_rows(self, rows: tuple[object, ...]) -> None:
        for row in rows:
            self._add_row(row)

    def _add_row(self, row: object) -> None:
        self.trade_count += 1
        if not isinstance(row, Mapping):
            self.volume_complete = False
            return
        market = _row_market_id(row)
        if market is not None:
            assert self.markets is not None
            self.markets.add(market)
        ts = _row_timestamp(row)
        self.first_ts = _earlier_ts(self.first_ts, ts)
        self.last_ts = _later_ts(self.last_ts, ts)
        self._add_notional(_row_trade_notional(row))

    def _add_notional(self, notional: float | None) -> None:
        if notional is None or notional <= 0:
            self.volume_complete = False
            return
        self.volume += notional

    def to_stats(self, *, truncated: bool, pages: int) -> _TradeWalkStats:
        assert self.markets is not None
        volume = self.volume if self.volume_complete else None
        return _TradeWalkStats(
            self.trade_count,
            len(self.markets),
            self.first_ts,
            self.last_ts,
            volume,
            truncated,
            pages,
        )


def _closed_params(proxy_wallet: str, *, end_epoch: int, cursor: str | None) -> dict[str, str]:
    # TIMESTAMP spine avoids REALIZED_PNL-first pages biasing wins under page caps.
    params = {
        "user": proxy_wallet,
        "status": "CLOSED",
        "end": str(end_epoch),
        "sort_by": "TIMESTAMP",
        "sort_direction": "ASC",
    }
    if cursor is None:
        params["limit"] = str(_PAGE_LIMIT)
    else:
        params["cursor"] = cursor
    return params


@dataclass(frozen=True)
class _ClosedRowOutcome:
    won: bool
    avg_price: float | None
    realized_pnl: float | None
    cost_basis: float | None


def _closed_row_outcome(row: object, *, end_epoch: int) -> _ClosedRowOutcome | None:
    if not isinstance(row, Mapping):
        return None
    closed_at = _row_timestamp_key(row, "last_event_at")
    if closed_at is None or closed_at >= end_epoch:
        return None
    avg = _row_float_keys(row, ("avg_price", "avgPrice"))
    pnl = _row_float_keys(row, ("realized_pnl", "realizedPnl"))
    won = pnl is not None and pnl > 0
    return _ClosedRowOutcome(
        won=won,
        avg_price=avg,
        realized_pnl=pnl,
        cost_basis=_closed_cost_basis(row, avg_price=avg),
    )


def _closed_cost_basis(row: Mapping[str, Any], *, avg_price: float | None) -> float | None:
    direct = _row_float_keys(row, ("initial_value", "initialValue", "total_bought", "totalBought"))
    if direct is not None and direct > 0:
        return direct
    size = _row_float_keys(row, ("size", "total_size", "totalSize"))
    if size is None or avg_price is None or size <= 0 or avg_price <= 0:
        return None
    return size * avg_price


def _earlier_ts(current: int | None, candidate: int | None) -> int | None:
    if candidate is None:
        return current
    if current is None:
        return candidate
    return min(current, candidate)


def _later_ts(current: int | None, candidate: int | None) -> int | None:
    if candidate is None:
        return current
    if current is None:
        return candidate
    return max(current, candidate)


def _row_trade_notional(row: Mapping[str, Any]) -> float | None:
    direct = _row_float_keys(row, ("notional_usdc", "notionalUsdc", "usdcSize", "usdc_size"))
    if direct is not None and direct > 0:
        return direct
    size = _row_float_keys(row, ("size",))
    price = _row_float_keys(row, ("price",))
    if size is None or price is None or size <= 0 or price <= 0:
        return None
    return size * price


def _row_market_id(row: Mapping[str, Any]) -> str | None:
    for key in ("conditionId", "condition_id", "market"):
        value = row.get(key)
        if isinstance(value, str) and value:
            return value
    return None


def _row_timestamp(row: Mapping[str, Any]) -> int | None:
    return _row_timestamp_key(row, "timestamp")


def _row_timestamp_key(row: Mapping[str, Any], key: str) -> int | None:
    value = row.get(key)
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return int(value)
    if isinstance(value, str) and value.isdigit():
        return int(value)
    return None


def _row_float(row: Mapping[str, Any], key: str) -> float | None:
    return _row_float_keys(row, (key,))


def _row_float_keys(row: Mapping[str, Any], keys: tuple[str, ...]) -> float | None:
    for key in keys:
        parsed = _parse_float(row.get(key))
        if parsed is not None:
            return parsed
    return None


def _parse_float(value: object) -> float | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, str):
        try:
            return float(value)
        except ValueError:
            return None
    return None


def build_http_hydrate_fetcher(
    client: httpx.AsyncClient | None = None,
) -> HydrateJsonFetcher:
    async def _fetch(path: str, params: Mapping[str, str]) -> object:
        if client is not None:
            response = await client.get(path, params=dict(params))
            response.raise_for_status()
            return response.json()
        async with httpx.AsyncClient(timeout=15.0) as owned:
            response = await owned.get(path, params=dict(params))
            response.raise_for_status()
            return response.json()

    return _fetch


def _user_stats_payload(body: object) -> dict[str, Any] | None:
    if not isinstance(body, Mapping):
        raise ValueError("user-stats body is not a mapping")
    data = body.get("data")
    if data is None:
        return None
    if not isinstance(data, Mapping):
        raise ValueError("user-stats data is not a mapping")
    return dict(data)


def _result(
    status: str,
    first: bool | None,
    payload: dict[str, Any],
    pages: int,
    *,
    horizon: datetime | None = None,
) -> HydrateWalkResult:
    return HydrateWalkResult(
        status=status,
        lifetime_is_first_trade=first,
        payload=payload,
        event_horizon_at=horizon,
        pages_used=pages,
    )
