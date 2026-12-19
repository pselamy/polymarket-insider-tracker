"""Durable pipeline counters retained after an abrupt worker stop."""

from __future__ import annotations

import sqlite3
from pathlib import Path


class Counters:
    """Record completed scoring and delivered ingestion callbacks in SQLite."""

    def __init__(self, directory: Path) -> None:
        self.path = directory / "pipeline.sqlite3"
        with self._connect() as db:
            db.execute("CREATE TABLE events (kind TEXT NOT NULL)")

    def _connect(self) -> sqlite3.Connection:
        db = sqlite3.connect(self.path)
        db.execute("PRAGMA synchronous=FULL")
        return db

    def record(self, kind: str) -> None:
        """Persist a single event before returning to the pipeline."""
        if kind not in {"trades ingested", "assessments scored", "clob refusals"}:
            raise ValueError("unknown pipeline counter")
        with self._connect() as db:
            db.execute("INSERT INTO events VALUES (?)", (kind,))

    @staticmethod
    def summary(directory: Path) -> dict[str, int]:
        """Read the committed event counts after worker termination."""
        result = {"trades ingested": 0, "assessments scored": 0, "clob refusals": 0}
        with sqlite3.connect(directory / "pipeline.sqlite3") as db:
            for kind, count in db.execute("SELECT kind, COUNT(*) FROM events GROUP BY kind"):
                result[kind] = count
        return result
