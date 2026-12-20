"""Durable pipeline counters retained after an abrupt worker stop."""

from __future__ import annotations

import logging
import sqlite3
from collections.abc import Callable
from pathlib import Path

logger = logging.getLogger(__name__)

KINDS = (
    "trades ingested",
    "assessments scored",
    "clob refusals",
    "detector failure rows persisted",
    "assessments above threshold",
    "alerts duplicate",
)


class Counters:
    """Record completed scoring and delivered ingestion callbacks in SQLite."""

    def __init__(self, directory: Path, on_failure: Callable[[], None] | None = None) -> None:
        self.path = directory / "pipeline.sqlite3"
        self._on_failure = on_failure
        with self._connect() as db:
            db.execute("CREATE TABLE events (kind TEXT NOT NULL)")

    def _connect(self) -> sqlite3.Connection:
        db = sqlite3.connect(self.path)
        db.execute("PRAGMA synchronous=FULL")
        return db

    def record(self, kind: str) -> None:
        """Persist a single event before returning to the pipeline."""
        if kind not in KINDS:
            raise ValueError("unknown pipeline counter")
        try:
            with self._connect() as db:
                db.execute("INSERT INTO events VALUES (?)", (kind,))
        except sqlite3.Error as exc:
            logger.error("Smoke counter write failed: %s", type(exc).__name__)
            if self._on_failure is not None:
                self._on_failure()

    @staticmethod
    def summary(directory: Path) -> dict[str, int]:
        """Read the committed event counts after worker termination."""
        result: dict[str, int] = dict.fromkeys(KINDS, 0)
        with sqlite3.connect(directory / "pipeline.sqlite3") as db:
            for kind, count in db.execute("SELECT kind, COUNT(*) FROM events GROUP BY kind"):
                result[kind] = count
        return result
