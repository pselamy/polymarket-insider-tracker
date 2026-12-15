"""A working fake of the documented Data API v2 cursor feed behind ``httpx.MockTransport``.

``FakeV2TradesServer`` models the documented v2 provider: a ``{data, pagination}`` envelope with
opaque cursors that carry the page position, newest-first rows from a synthetic ledger, and an exact
``has_more``/``next_cursor`` pair so an empty or short page never ends a walk on its own. The first
page request sends ``limit``; continuation requests send only ``cursor`` plus the same filters, the
way the walk issues them. ``fail_next`` injects one arbitrary JSON body (for example a malformed
pagination object) for the next physical request. Every wallet and transaction is synthetic and
every request is recorded.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field

import httpx

from polymarket_insider_tracker.shapes import string_keyed
from tests.fakes.trades import (
    FakeClock,
    Fault,
    ProviderFake,
    RecordedRequest,
    fault_response,
    sort_timestamp,
)

V2_PAGE_LIMIT = 1000
CACHE_CONTROL = "public, max-age=300"
_CF_CACHE_STATUS = "MISS"
_CURSOR_PREFIX = "cursor-"


def _v2_transaction_of(row: object) -> object:
    mapping = string_keyed(row)
    return mapping.get("transaction_hash") if mapping is not None else None


@dataclass(frozen=True)
class _V2LedgerEntry:
    row: object
    taker: bool
    sequence: int


@dataclass
class FakeV2TradesServer(ProviderFake):
    """A cursor-paged v2 provider; ``page_size`` lets a small test span several pages."""

    clock: Callable[[], float] = field(default_factory=lambda: FakeClock(0.0))
    page_size: int = V2_PAGE_LIMIT
    requests: list[RecordedRequest] = field(default_factory=list[RecordedRequest])
    _ledger: list[_V2LedgerEntry] = field(default_factory=list[_V2LedgerEntry])
    _faults: list[Fault] = field(default_factory=list[Fault])
    _injected: list[object] = field(default_factory=list[object])
    _raw_injected: list[bytes] = field(default_factory=list[bytes])
    served_bodies: list[bytes] = field(default_factory=list[bytes])

    def __post_init__(self) -> None:
        self._bind_http()

    def publish(self, row: object, *, taker: bool = True) -> None:
        """Append one v2-shaped row (build with ``v2_row(trade_row(...))``) or raw test value."""
        mapping = string_keyed(row)
        stored: object = dict(mapping) if mapping is not None else row
        self._ledger.append(_V2LedgerEntry(stored, taker, len(self._ledger)))

    def retract(self, transaction_hash: str) -> int:
        """Drop every ledger row of ``transaction_hash``, modelling a provider rewrite."""
        before = len(self._ledger)
        self._ledger = [
            entry for entry in self._ledger if _v2_transaction_of(entry.row) != transaction_hash
        ]
        return before - len(self._ledger)

    def fail_next(self, body: object, times: int = 1) -> None:
        """Serve ``body`` (a ``Fault`` or arbitrary JSON value) for the next ``times`` requests."""
        if isinstance(body, Fault):
            self._faults.extend([body] * times)
            return
        self._injected.extend([body] * times)

    def fail_next_raw(self, content: bytes) -> None:
        """Serve ``content`` (a non-JSON body) for the next physical request instead of a page."""
        self._raw_injected.append(content)

    @property
    def row_count(self) -> int:
        return len(self._ledger)

    @property
    def rows(self) -> list[object]:
        """The raw published rows, in publication order."""
        return [entry.row for entry in self._ledger]

    def __call__(self, request: httpx.Request) -> httpx.Response:
        params = self._http.record(request)
        if self._faults:
            return fault_response(self._faults.pop(0), request)
        if self._injected:
            return httpx.Response(200, json=self._injected.pop(0), request=request)
        if self._raw_injected:
            return httpx.Response(200, content=self._raw_injected.pop(0), request=request)
        return self._serve_page(params, request)

    def _serve_page(self, params: Mapping[str, str], request: httpx.Request) -> httpx.Response:
        """Serve one page and record the exact bytes plus the provider-cache headers.

        ``age`` is stamped with the page's 1-based position so a caller can prove the combined page
        carried the *last* page's headers.
        """
        body = json.dumps(self._page_envelope(params)).encode()
        self.served_bodies.append(body)
        headers = {
            "content-type": "application/json",
            "cache-control": CACHE_CONTROL,
            "cf-cache-status": _CF_CACHE_STATUS,
            "age": str(len(self.served_bodies)),
        }
        return httpx.Response(200, content=body, headers=headers, request=request)

    def _filtered_entries(self, params: Mapping[str, str]) -> list[_V2LedgerEntry]:
        taker_only = params.get("taker_only") == "true"
        return [entry for entry in self._ledger if entry.taker or not taker_only]

    def _page_envelope(self, params: Mapping[str, str]) -> dict[str, object]:
        offset = self._offset(params.get("cursor"))
        limit = (
            self.page_size
            if "cursor" in params
            else min(int(params.get("limit", str(self.page_size))), self.page_size)
        )
        ordered = sorted(
            self._filtered_entries(params),
            key=lambda entry: (-sort_timestamp(entry.row), -entry.sequence),
        )
        page = [entry.row for entry in ordered[offset : offset + limit]]
        next_offset = offset + limit
        has_more = next_offset < len(ordered)
        next_cursor = f"{_CURSOR_PREFIX}{next_offset}" if has_more else None
        return {
            "data": page,
            "pagination": {"next_cursor": next_cursor, "has_more": has_more},
        }

    def body_sha256(self, params: Mapping[str, str]) -> str:
        """Digest of the body the server would serve now for ``params``."""
        return hashlib.sha256(json.dumps(self._page_envelope(params)).encode()).hexdigest()

    @staticmethod
    def _offset(cursor: str | None) -> int:
        if cursor is None:
            return 0
        return int(cursor.removeprefix(_CURSOR_PREFIX))
