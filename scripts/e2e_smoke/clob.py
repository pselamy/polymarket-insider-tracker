"""Guarded CLOB reads using the installed py-clob-client endpoint contract.

GET /simplified-markets starts at next_cursor=MA== and follows next_cursor
until empty or LTE=. GET /markets/{condition_id} reads one market.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from threading import Lock
from typing import NoReturn, cast
from urllib.parse import quote

import httpx
from scripts.e2e_smoke.policy import Refused

from polymarket_insider_tracker.ingestor.clob_client import ClobClient
from polymarket_insider_tracker.ingestor.models import Market


class GuardedClob(ClobClient):
    """Use the guarded async client from metadata sync worker threads."""

    def __init__(self, client: httpx.AsyncClient, loop: asyncio.AbstractEventLoop) -> None:
        self._http_client = client
        self._loop = loop
        self._refusals = 0
        self._lock = Lock()
        self.on_refusal: Callable[[], None] | None = None

    @property
    def refusals(self) -> int:
        with self._lock:
            return self._refusals

    def _refuse(self) -> NoReturn:
        with self._lock:
            self._refusals += 1
            if self.on_refusal is not None:
                self.on_refusal()
        raise Refused("CLOB method is not allowed")

    def _get(self, path: str, params: dict[str, str | None] | None = None) -> object:
        async def request() -> object:
            response = await self._http_client.get(
                f"https://clob.polymarket.com{path}", params=params
            )
            response.raise_for_status()
            return response.json()

        return asyncio.run_coroutine_threadsafe(request(), self._loop).result()

    def get_markets(self, active_only: bool = True) -> list[Market]:
        markets: list[Market] = []
        cursor: str | None = "MA=="
        while True:
            page, cursor = self.get_markets_page(cursor, active_only)
            markets.extend(page)
            if self.is_terminal_cursor(cursor):
                return markets

    def get_markets_page(
        self, cursor: str | None, active_only: bool = True
    ) -> tuple[list[Market], str | None]:
        """Keep listing requests on the guarded transport when a sync resumes."""
        response = self._get("/simplified-markets", params={"next_cursor": cursor or "MA=="})
        if not isinstance(response, dict):
            raise ValueError("invalid CLOB page")
        page = cast(dict[str, object], response)
        markets = self._extract_page_markets(
            cast(list[dict[str, object]], page["data"]), active_only
        )
        next_cursor = page.get("next_cursor")
        if next_cursor is not None and not isinstance(next_cursor, str):
            raise ValueError("invalid CLOB cursor")
        return markets, next_cursor

    def get_market(self, condition_id: str) -> Market:
        response = self._get(f"/markets/{quote(condition_id, safe='')}")
        if not isinstance(response, dict):
            raise ValueError("invalid CLOB market")
        return Market.from_dict(cast(dict[str, object], response))

    def get_orderbook(self, token_id: str) -> NoReturn:
        del token_id
        self._refuse()

    def get_orderbooks(self, token_ids: list[str]) -> NoReturn:
        del token_ids
        self._refuse()

    def get_midpoint(self, token_id: str) -> NoReturn:
        del token_id
        self._refuse()

    def get_price(self, token_id: str, side: str = "BUY") -> NoReturn:
        del token_id, side
        self._refuse()

    def health_check(self) -> NoReturn:
        self._refuse()

    def get_server_time(self) -> NoReturn:
        self._refuse()
