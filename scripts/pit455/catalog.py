"""Record only the metadata needed to propose the #455 comparison seal."""

from __future__ import annotations

import asyncio
import json
import sqlite3
from collections.abc import Awaitable, Callable, Iterator
from dataclasses import dataclass, field
from pathlib import Path

import httpx

from polymarket_insider_tracker.shapes import string_keyed
from scripts.pit455 import protocol
from scripts.pit455.budget import CaptureStopped, Mode, capture_root, ledger
from scripts.pit455.fetch import Recorder, recorder_client
from scripts.pit455.protocol import (
    choose_controls,
    parse_market,
    parse_seal,
    required_list,
    required_text,
)


def _binary_tokens(row: dict[str, object], version: str) -> tuple[str, str] | None:
    labels = required_list({"labels": json.loads(required_text(row, "outcomes"))}, "labels")
    if labels not in (["Yes", "No"], ["No", "Yes"]):
        return None
    assets = (
        row.get("positionIds")
        if version == "v2"
        else json.loads(required_text(row, "clobTokenIds"))
    )
    tokens = required_list({"assets": assets}, "assets")
    if len(tokens) != 2 or not all(isinstance(item, str) for item in tokens):
        raise ValueError("binary market requires two string outcome identifiers")
    yes_index = labels.index("Yes")
    return str(tokens[yes_index]), str(tokens[1 - yes_index])


def _project_market(raw: object, event: str, tag: int) -> dict[str, object] | None:
    row = string_keyed(raw)
    if row is None:
        raise ValueError("catalog requires market records")
    if row.get("endDate") is None:
        return None
    version = required_text(row, "version")
    tokens = _binary_tokens(row, version)
    if tokens is None:
        return None
    projected: dict[str, object] = {
        "condition_id": required_text(row, "conditionId"),
        "question": required_text(row, "question"),
        "event_slug": event,
        "topic_tag_id": tag,
        "deadline_utc": required_text(row, "endDate"),
        "protocol_version": version,
        "yes_token": tokens[0],
        "no_token": tokens[1],
    }
    parse_market(projected)
    return projected


def _event_markets(raw: object, tag: int) -> Iterator[dict[str, object]]:
    event = string_keyed(raw)
    if event is None:
        raise ValueError("catalog requires event records")
    slug = required_text(event, "slug")
    for item in required_list(event, "markets"):
        projected = _project_market(item, slug, tag)
        if projected is not None:
            yield projected


@dataclass(frozen=True)
class CatalogPage:
    markets: list[dict[str, object]]
    next_cursor: str | None

    @classmethod
    def from_response(cls, raw: object, tag: int) -> CatalogPage:
        response = string_keyed(raw)
        if response is None:
            raise ValueError("catalog requires an event page")
        cursor = _cursor(response)
        markets = [
            market
            for event in required_list(response, "events")
            for market in _event_markets(event, tag)
        ]
        return cls(markets, cursor)


def _cursor(response: dict[str, object]) -> str | None:
    cursor = response.get("next_cursor")
    if cursor is not None and (not isinstance(cursor, str) or not cursor.strip()):
        raise ValueError("catalog continuation cursor must be a nonempty string")
    if response.get("has_more", cursor is not None) is not (cursor is not None):
        raise ValueError("catalog continuation state and cursor disagree")
    return cursor


@dataclass
class CatalogWalk:
    directory: Path
    pages: list[CatalogPage] = field(default_factory=list[CatalogPage], init=False)

    @property
    def cursor(self) -> str | None:
        return self.pages[-1].next_cursor if self.pages else None

    @property
    def complete(self) -> bool:
        return bool(self.pages) and self.cursor is None

    def _path(self) -> Path:
        return self.directory / f"{len(self.pages):04d}.json"

    def _check(self, page: CatalogPage) -> None:
        if self.complete or page.next_cursor in {saved.next_cursor for saved in self.pages}:
            raise CaptureStopped("catalog page after termination or repeated cursor")

    def load(self) -> None:
        for path in sorted(self.directory.glob("*.json")):
            if path != self._path():
                raise CaptureStopped("missing recorded catalog page")
            page = _read_page(path)
            self._check(page)
            self.pages.append(page)

    def save(self, page: CatalogPage) -> None:
        self._check(page)
        self.directory.mkdir(mode=0o700, exist_ok=True)
        _write_json(self._path(), {"markets": page.markets, "next_cursor": page.next_cursor})
        self.pages.append(page)


def _read_page(path: Path) -> CatalogPage:
    record = string_keyed(json.loads(path.read_text(encoding="utf-8")))
    if record is None:
        raise ValueError("invalid catalog checkpoint")
    records = required_list(record, "markets")
    return CatalogPage([_read_market(row) for row in records], _cursor(record))


def _read_market(raw: object) -> dict[str, object]:
    record = string_keyed(raw)
    if record is None:
        raise ValueError("invalid projected market")
    parse_market(record)
    return record


def _write_json(path: Path, payload: dict[str, object]) -> None:
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
    temporary.replace(path)


def _params(tag: int, cursor: str | None) -> tuple[tuple[str, str], ...]:
    params = [
        ("limit", str(protocol.CATALOG_PAGE_SIZE)),
        ("tag_id", str(tag)),
        ("version", "v1"),
        ("version", "v2"),
    ]
    if cursor is not None:
        params.append(("after_cursor", cursor))
    return tuple(params)


async def _walk_catalog(walk: CatalogWalk, recorder: Recorder, tag: int) -> None:
    while not walk.complete:
        response = await recorder.page(_params(tag, walk.cursor), catalog=True)
        try:
            page = CatalogPage.from_response(response, tag)
        except ValueError:
            raise CaptureStopped("provider returned invalid catalog metadata") from None
        walk.save(page)


def _catalog_rows(walk: CatalogWalk) -> list[dict[str, object]]:
    return [row for page in walk.pages for row in page.markets]


def _target(rows: list[dict[str, object]]) -> dict[str, object]:
    targets = [
        row
        for row in rows
        if str(row["question"]).casefold() == protocol.TARGET_QUESTION.casefold()
    ]
    if len(targets) != 1:
        raise CaptureStopped("catalog must contain exactly one registered target question")
    return targets[0]


def _propose(walk: CatalogWalk, approval: str, tag: int) -> dict[str, object]:
    rows = _catalog_rows(walk)
    target = _target(rows)
    candidates = [row for row in rows if row is not target]
    controls = choose_controls(parse_market(target), [parse_market(row) for row in candidates])
    proposal: dict[str, object] = {
        "catalog_provenance": f"{protocol.CATALOG_URL}; topic tag {tag}; approval {approval}",
        "target": target,
        "candidates": candidates,
        "controls": [market.condition for market in controls],
    }
    parse_seal(json.dumps(proposal).encode())
    return proposal


async def collect_catalog(
    folder: Path,
    *,
    transport: httpx.AsyncBaseTransport | None = None,
    pause: Callable[[float], Awaitable[None]] = asyncio.sleep,
) -> int:
    approval, tag = protocol.CATALOG_APPROVAL, protocol.CATALOG_TAG_ID
    if not approval or tag is None:
        raise ValueError("catalog approval reference and registered topic tag are pending")
    with ledger(folder, None, Mode.CATALOG) as budget:
        walk = CatalogWalk(folder / "catalog")
        walk.load()
        async with recorder_client(transport) as client:
            recorder = Recorder(budget, protocol.MAX_ATTEMPTS, client, pause)
            await _walk_catalog(walk, recorder, tag)
        _write_json(folder / "proposed-market-seal.json", _propose(walk, approval, tag))
        return budget.used()


def _run_catalog(argv: list[str]) -> None:
    from absl import app

    if len(argv) != 1:
        raise app.UsageError("catalog uses only the registered tag and fixed capture folder")
    try:
        used = asyncio.run(collect_catalog(capture_root()))
    except (OSError, sqlite3.Error) as exc:
        raise app.UsageError(f"could not write catalog: {type(exc).__name__}") from None
    except (CaptureStopped, ValueError) as exc:
        raise app.UsageError(str(exc)) from None
    print(json.dumps({"attempts_used": used}))


def main() -> None:
    from absl import app

    app.run(_run_catalog)


if __name__ == "__main__":
    main()
