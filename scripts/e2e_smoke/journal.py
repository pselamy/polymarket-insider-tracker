"""Durable write-ahead attempt evidence and recoverable JSONL export."""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path
from threading import Lock


class Journal:
    """Record each reserved attempt before sending and persist its outcome."""

    def __init__(self, directory: Path) -> None:
        self._directory = directory
        self._lock = Lock()
        with self._connect() as db:
            db.execute("CREATE TABLE attempts (id INTEGER PRIMARY KEY, record TEXT NOT NULL)")

    def _connect(self) -> sqlite3.Connection:
        db = sqlite3.connect(self._directory / "attempts.sqlite3")
        db.execute("PRAGMA synchronous=FULL")
        return db

    def begin(self, record: dict[str, object]) -> int:
        """Commit the reservation before any network operation can start."""
        with self._lock, self._connect() as db:
            cursor = db.execute("INSERT INTO attempts (record) VALUES (?)", (json.dumps(record),))
            assert cursor.lastrowid is not None
            return cursor.lastrowid

    def finish(self, attempt: int, record: dict[str, object]) -> None:
        """Commit the outcome for a previously recorded reservation."""
        with self._lock, self._connect() as db:
            db.execute("UPDATE attempts SET record = ? WHERE id = ?", (json.dumps(record), attempt))

    @staticmethod
    def export(directory: Path) -> None:
        """Export all attempts, including interrupted requests, after worker termination."""
        with sqlite3.connect(directory / "attempts.sqlite3") as db:
            rows = db.execute("SELECT record FROM attempts ORDER BY id").fetchall()
        with (directory / "attempts.jsonl").open("w", encoding="utf-8") as stream:
            for (record,) in rows:
                stream.write(record + "\n")
