"""Single, restart-safe request ledger for the issue #455 approval."""

from __future__ import annotations

import fcntl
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

from scripts.pit455.protocol import APPROVAL, MAX_ATTEMPTS, PILOT_LIMIT


class CaptureStopped(RuntimeError):
    """The last saved page can be resumed under an approved cap."""


class Mode(StrEnum):
    PILOT = "pilot"
    ESTIMATE = "estimate"
    CONTINUE = "continue"


def capture_root() -> Path:
    return Path(getpwuid(os.getuid()).pw_dir) / ".local" / "state" / "pit455"


@dataclass(frozen=True)
class Ledger:
    db: sqlite3.Connection

    def used(self) -> int:
        count: int = self.db.execute("SELECT COUNT(*) FROM attempts").fetchone()[0]
        return count

    def charge(self, ceiling: int) -> None:
        if self.used() >= ceiling:
            raise CaptureStopped("cumulative request cap exhausted")
        waiting = self.db.execute("SELECT retry_at FROM study").fetchone()[0] - time()
        if waiting > 0:
            raise CaptureStopped(f"provider wait still in effect for {ceil(waiting)} seconds")
        with self.db:
            self.db.execute("INSERT INTO attempts DEFAULT VALUES")

    def defer(self, retry_at: float) -> None:
        with self.db:
            self.db.execute("UPDATE study SET retry_at = MAX(retry_at, ?)", (retry_at,))

    def ceiling(self, mode: Mode, cap: int) -> int:
        used = self.used()
        if not 1 <= cap <= MAX_ATTEMPTS - used:
            raise CaptureStopped(f"cap exceeds the remaining budget of {MAX_ATTEMPTS - used}")
        _validate_mode(mode, used, cap)
        return used + cap


def _validate_mode(mode: Mode, used: int, cap: int) -> None:
    if mode is Mode.PILOT and (used or cap > PILOT_LIMIT):
        raise CaptureStopped(f"pilot is a single command for at most {PILOT_LIMIT} attempts")
    if mode is Mode.CONTINUE and not used:
        raise CaptureStopped("start with the pilot command")


def _initialize(db: sqlite3.Connection, fingerprint: str) -> None:
    with db:
        db.execute("CREATE TABLE attempts (id INTEGER PRIMARY KEY)")
        db.execute("CREATE TABLE study (approval TEXT, seal TEXT, retry_at REAL NOT NULL)")
        db.execute("INSERT INTO study VALUES (?, ?, 0)", (APPROVAL, fingerprint))


def _identity(db: sqlite3.Connection, fingerprint: str) -> None:
    try:
        row = db.execute("SELECT approval, seal FROM study").fetchone()
    except sqlite3.Error:
        raise CaptureStopped("unrecognized request ledger; preserve it for review") from None
    if row != (APPROVAL, fingerprint):
        raise CaptureStopped("request ledger belongs to a different approval or market seal")


def _may_create(folder: Path, opened: bool, mode: Mode) -> bool:
    pages_present = (folder / "condition").exists() or (folder / "user").exists()
    return mode is Mode.PILOT and not opened and not pages_present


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
def ledger(folder: Path, fingerprint: str, mode: Mode) -> Generator[Ledger]:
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
            _identity(db, fingerprint)
            yield Ledger(db)
