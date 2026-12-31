"""Recorded Data API v2 query parameters, cursor chains and trade observations."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from pathlib import Path
from time import time
from typing import Literal

from polymarket_insider_tracker.ingestor.trade_row_v2 import parse_v2_trade_row
from polymarket_insider_tracker.ingestor.trade_rows import InvalidRow, TradeObservation
from polymarket_insider_tracker.ingestor.v2_page import V2_PAGE_LIMIT, V2PageRequest, parse_v2_page
from polymarket_insider_tracker.shapes import string_keyed

TRADE_FIELDS = (
    "proxy_wallet",
    "condition_id",
    "token_id",
    "transaction_hash",
    "timestamp",
    "side",
    "price",
    "size",
)


def hex_id(value: str, digits: int) -> str:
    if re.fullmatch(rf"0x[0-9a-f]{{{digits}}}", value.lower()) is None:
        raise ValueError(f"expected a {digits}-digit hexadecimal ID")
    return value.lower()


@dataclass(frozen=True)
class Query:
    kind: Literal["condition", "user"]
    value: str
    taker_only: bool = False
    end: int = 0

    def params(self, cursor: str | None) -> dict[str, str]:
        params = {self.kind: self.value, "taker_only": str(self.taker_only).lower()}
        if self.kind == "user":
            params.update(start="1", end=str(self.end))
        if cursor is None:
            params["limit"] = str(V2_PAGE_LIMIT)
        else:
            params["cursor"] = cursor
        return params

    def directory(self, root: Path) -> Path:
        if self.kind == "user":
            return root / "user" / hex_id(self.value, 40) / str(self.end)
        return (
            root
            / "condition"
            / hex_id(self.value, 64)
            / ("volume" if self.taker_only else "participants")
        )


def _trade_fields(raw: object) -> dict[str, object] | None:
    row = string_keyed(raw)
    if row is None:
        return None
    return {key: row[key] for key in TRADE_FIELDS if isinstance(row.get(key), (str, int, float))}


@dataclass(frozen=True)
class TradeRows:
    valid: dict[str, TradeObservation]
    malformed: int


@dataclass
class Walk:
    root: Path
    query: Query
    rows: list[object] = field(default_factory=list[object], init=False)
    page_count: int = field(default=0, init=False)
    complete: bool = field(default=False, init=False)
    cursor: str | None = field(default=None, init=False)
    _seen: set[str] = field(default_factory=set[str], init=False)

    def _path(self) -> Path:
        return self.query.directory(self.root) / f"{self.page_count:04d}.json"

    def _accept(self, body: object) -> dict[str, object]:
        if self.complete:
            raise ValueError("page after end of cursor walk")
        request = V2PageRequest(self.query.taker_only, 0, self.query.end, self.cursor)
        page = parse_v2_page(request, body, received_at=0)
        if len(page.rows) > V2_PAGE_LIMIT:
            raise ValueError("recorded page exceeds the trade row limit")
        cursor = page.pagination.next_cursor
        rows = [_trade_fields(row) for row in page.rows]
        self._remember_cursor(cursor)
        self.cursor = cursor
        self.complete = not page.pagination.has_more
        self.rows.extend(rows)
        self.page_count += 1
        return {
            "data": rows,
            "pagination": {"has_more": page.pagination.has_more, "next_cursor": cursor},
        }

    def _remember_cursor(self, cursor: str | None) -> None:
        if cursor is None:
            return
        if not cursor or cursor in self._seen:
            raise ValueError("empty or repeated continuation cursor")
        self._seen.add(cursor)

    def save(self, body: object) -> None:
        path = self._path()
        request = self.query.params(self.cursor)
        captured = self._accept(body)
        path.parent.mkdir(parents=True, exist_ok=True)
        temporary = path.with_suffix(".tmp")
        temporary.write_text(json.dumps({"request": request, "body": captured}), encoding="utf-8")
        temporary.replace(path)

    def load(self) -> Walk:
        for path in sorted(self.query.directory(self.root).glob("*.json")):
            if path != self._path():
                raise ValueError("missing recorded page")
            self._read_page(path)
        return self

    def _read_page(self, path: Path) -> None:
        record = string_keyed(json.loads(path.read_text(encoding="utf-8")))
        if record is None or record.get("request") != self.query.params(self.cursor):
            raise ValueError("recorded request does not match the cursor walk")
        self._accept(record.get("body"))

    def trades(self) -> dict[str, TradeObservation]:
        return self.trade_rows().valid

    def trade_rows(self) -> TradeRows:
        """Use live trade identity and count malformed observations before deduplication."""
        now = int(time())
        valid: dict[str, TradeObservation] = {}
        malformed = 0
        for raw in self.rows:
            trade = self._trade(raw, now)
            if trade is None:
                malformed += 1
            else:
                valid[trade.identity] = trade
        return TradeRows(valid, malformed)

    def _trade(self, raw: object, now: int) -> TradeObservation | None:
        trade = parse_v2_trade_row(raw, now=now)
        if isinstance(trade, InvalidRow):
            return None
        try:
            hex_id(trade.event.wallet_address, 40)
            condition = hex_id(trade.event.market_id, 64)
        except ValueError:
            return None
        self._check_scope(trade, condition)
        return trade

    def _check_scope(self, trade: TradeObservation, condition: str) -> None:
        if self.query.kind == "condition" and condition != self.query.value:
            raise ValueError("recorded trade belongs to a different condition")
        if self.query.kind == "user" and trade.provider_timestamp > self.query.end:
            raise ValueError("recorded trade exceeds the user query cutoff")


def wallet_anchors(rows: list[TradeObservation]) -> dict[str, TradeObservation]:
    """Use each wallet's first study fill as its point-in-time history cutoff."""
    anchors: dict[str, TradeObservation] = {}
    for row in rows:
        anchors.setdefault(row.event.wallet_address.lower(), row)
    return anchors


def wallet_query(wallet: str, anchor: TradeObservation) -> Query:
    return Query("user", wallet, end=anchor.provider_timestamp)


def study_trades(trades: TradeRows, start: int, end: int) -> list[TradeObservation]:
    return sorted(
        (row for row in trades.valid.values() if start <= row.provider_timestamp < end),
        key=lambda row: (row.provider_timestamp, row.identity),
    )
