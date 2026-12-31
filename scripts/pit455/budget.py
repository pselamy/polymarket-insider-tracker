"""Single, restart-safe request ledger for the issue #455 approval."""

from __future__ import annotations

import fcntl
import json
import os
import sqlite3
from collections.abc import Generator
from contextlib import closing, contextmanager
from dataclasses import dataclass
from enum import StrEnum
from math import ceil
from pathlib import Path
from pwd import getpwuid
from time import time
from typing import TextIO

from scripts.pit455 import protocol


class CaptureStopped(RuntimeError):
    """The last saved page can be resumed under an approved cap."""


class Mode(StrEnum):
    CATALOG = "catalog"
    PILOT = "pilot"
    ESTIMATE = "estimate"
    CONTINUE = "continue"


def capture_root() -> Path:
    return Path(getpwuid(os.getuid()).pw_dir) / ".local" / "state" / "pit455"


def _saved_pages(folder: Path, pattern: str) -> int:
    return sum(1 for _ in folder.glob(pattern))


@dataclass(frozen=True)
class Ledger:
    db: sqlite3.Connection
    folder: Path

    def used(self) -> int:
        count: int = self.db.execute("SELECT COUNT(*) FROM attempts").fetchone()[0]
        return count

    def catalog_used(self) -> int:
        count: int = self.db.execute("SELECT COUNT(*) FROM attempts WHERE catalog = 1").fetchone()[
            0
        ]
        return count

    def charge(self, ceiling: int, *, catalog: bool = False) -> None:
        if self.used() >= min(ceiling, protocol.MAX_ATTEMPTS):
            raise CaptureStopped("cumulative request cap exhausted")
        if catalog and self.catalog_used() >= protocol.CATALOG_LIMIT:
            raise CaptureStopped("catalog request cap exhausted")
        waiting = self.db.execute("SELECT retry_at FROM study").fetchone()[0] - time()
        if waiting > 0:
            raise CaptureStopped(f"provider wait still in effect for {ceil(waiting)} seconds")
        with self.db:
            self.db.execute("INSERT INTO attempts (catalog) VALUES (?)", (catalog,))

    def defer(self, retry_at: float) -> None:
        with self.db:
            self.db.execute("UPDATE study SET retry_at = MAX(retry_at, ?)", (retry_at,))

    def ceiling(self, mode: Mode, cap: int) -> int:
        used = self.used()
        remaining = protocol.MAX_ATTEMPTS - used
        if not 1 <= cap <= remaining:
            raise CaptureStopped(f"cap exceeds the remaining budget of {remaining}")
        if mode is Mode.PILOT:
            self._pilot_cap(cap, used - self.catalog_used())
        if mode is Mode.CONTINUE and used == self.catalog_used():
            raise CaptureStopped("start with the pilot command")
        return used + cap

    def _pilot_cap(self, cap: int, trade_attempts: int) -> None:
        if cap > protocol.PILOT_LIMIT - trade_attempts or _saved_pages(
            self.folder, "condition/**/*.json"
        ):
            raise CaptureStopped(
                f"pilot is a single command for at most {protocol.PILOT_LIMIT} attempts "
                "with an unspent attempt available after a failed first page"
            )

    def verify_page_floor(self) -> None:
        catalog = self.catalog_used()
        trade_pages = _saved_pages(self.folder, "condition/**/*.json") + _saved_pages(
            self.folder, "user/**/*.json"
        )
        if (
            catalog < _saved_pages(self.folder, "catalog/*.json")
            or self.used() - catalog < trade_pages
        ):
            raise CaptureStopped("request ledger has fewer attempts than saved pages")


def _envelope() -> str:
    return json.dumps(
        {
            "catalog_approval": protocol.CATALOG_APPROVAL,
            "catalog_tag_id": protocol.CATALOG_TAG_ID,
            "catalog_limit": protocol.CATALOG_LIMIT,
            "catalog_page_size": protocol.CATALOG_PAGE_SIZE,
            "max_attempts": protocol.MAX_ATTEMPTS,
            "pilot_limit": protocol.PILOT_LIMIT,
            "wallet_page_limit": protocol.WALLET_PAGE_LIMIT,
            "pace_seconds": protocol.PACE_SECONDS,
            "deadline_seconds": protocol.DEADLINE_SECONDS,
        },
        sort_keys=True,
    )


def _initialize(db: sqlite3.Connection, fingerprint: str | None) -> None:
    with db:
        db.execute("CREATE TABLE attempts (id INTEGER PRIMARY KEY, catalog INTEGER NOT NULL)")
        db.execute(
            "CREATE TABLE study (approval TEXT, seal TEXT, retry_at REAL NOT NULL, envelope TEXT)"
        )
        db.execute(
            "INSERT INTO study VALUES (?, ?, 0, ?)", (protocol.APPROVAL, fingerprint, _envelope())
        )


def _stored_seal(db: sqlite3.Connection) -> str | None:
    try:
        row: tuple[str, str | None, str] | None = db.execute(
            "SELECT approval, seal, envelope FROM study"
        ).fetchone()
    except sqlite3.Error:
        raise CaptureStopped("unrecognized request ledger; preserve it for review") from None
    if row is None:
        raise CaptureStopped("empty request ledger; preserve it for review")
    approval, seal, envelope = row
    if (approval, envelope) != (protocol.APPROVAL, _envelope()):
        raise CaptureStopped("request ledger belongs to a different approval or set of limits")
    return seal


def _bind_seal(
    db: sqlite3.Connection, stored: str | None, fingerprint: str | None, mode: Mode
) -> None:
    if stored == fingerprint:
        return
    if stored is not None or fingerprint is None or mode is not Mode.PILOT:
        raise CaptureStopped("request ledger belongs to a different approval or market seal")
    with db:
        db.execute("UPDATE study SET seal = ?", (fingerprint,))


def _may_create(folder: Path, opened: bool, mode: Mode) -> bool:
    pages_present = any((folder / kind).exists() for kind in ("catalog", "condition", "user"))
    return mode in {Mode.CATALOG, Mode.PILOT} and not opened and not pages_present


def _fixed_folder(folder: Path) -> None:
    fixed = capture_root()
    if folder != fixed or folder.resolve() != fixed:
        raise ValueError(f"use the fixed capture folder {fixed}")


def _prepare(path: Path, lock: TextIO, mode: Mode) -> bool:
    if path.is_file():
        return False
    if not _may_create(path.parent, bool(lock.read()), mode):
        raise CaptureStopped("missing request ledger; preserve capture state for review")
    lock.write("ledger initialized\n")
    lock.flush()
    os.fsync(lock.fileno())
    return True


@contextmanager
def ledger(folder: Path, fingerprint: str | None, mode: Mode) -> Generator[Ledger]:
    _fixed_folder(folder)
    folder.mkdir(mode=0o700, parents=True, exist_ok=True)
    path = folder / "requests.sqlite3"
    with (folder / "capture.lock").open("a+") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        lock.seek(0)
        new = _prepare(path, lock, mode)
        location = path.as_uri() if new else f"{path.as_uri()}?mode=rw"
        with closing(sqlite3.connect(location, uri=True)) as db:
            if new:
                _initialize(db, fingerprint)
            opened = Ledger(db, folder)
            stored = _stored_seal(db)
            opened.verify_page_floor()
            _bind_seal(db, stored, fingerprint, mode)
            yield opened
