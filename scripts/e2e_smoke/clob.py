"""CLOB substitute with a zero-request budget."""

from __future__ import annotations

from collections.abc import Callable
from threading import Lock
from typing import NoReturn

from scripts.e2e_smoke.policy import Refused

from polymarket_insider_tracker.ingestor.clob_client import ClobClient


class RefusedClob(ClobClient):
    """Never construct or invoke the underlying CLOB client."""

    def __init__(self) -> None:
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
        raise Refused("CLOB destination has zero budget")

    def get_markets(self, active_only: bool = True) -> NoReturn:
        del active_only
        self._refuse()

    def get_market(self, condition_id: str) -> NoReturn:
        del condition_id
        self._refuse()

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
