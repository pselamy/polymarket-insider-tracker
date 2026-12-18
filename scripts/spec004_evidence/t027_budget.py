"""Durable, fail-closed request-start accounting for one T027 run."""

import math
import sqlite3
import time
from collections.abc import Callable
from pathlib import Path
from typing import Literal

import httpx

Phase = Literal["capture", "read1", "read2"]
CAPS = {"capture": 22_000, "read1": 800, "read2": 200}
CAPTURE_SECONDS = 26 * 3600
RUN_SECONDS = 29 * 3600
LEDGER = "request-budget.sqlite3"


class BudgetExhausted(RuntimeError):
    """The request must not be sent."""


class RequestBudget:
    def __init__(
        self,
        directory: Path,
        phase: Phase,
        *,
        create: bool = False,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self.path = directory / LEDGER
        self.phase = phase
        self.clock = clock
        if create:
            with sqlite3.connect(self.path) as db:
                db.execute("CREATE TABLE attempts (phase TEXT NOT NULL, started REAL NOT NULL)")
        if not self.path.is_file():
            raise BudgetExhausted("missing request ledger")

    async def __call__(self, _request: httpx.Request) -> None:
        with sqlite3.connect(self.path, isolation_level="IMMEDIATE") as db:
            db.execute("BEGIN IMMEDIATE")
            rows = db.execute("SELECT phase, COUNT(*) FROM attempts GROUP BY phase").fetchall()
            counts = dict(rows)
            first, last = db.execute("SELECT MIN(started), MAX(started) FROM attempts").fetchone()
            now = self.clock()
            self.check(counts, first, last, now)
            db.execute("INSERT INTO attempts VALUES (?, ?)", (self.phase, now))

    def exhausted(self) -> bool:
        with sqlite3.connect(self.path) as db:
            counts = dict(db.execute("SELECT phase, COUNT(*) FROM attempts GROUP BY phase"))
            first, last = db.execute("SELECT MIN(started), MAX(started) FROM attempts").fetchone()
        try:
            self.check(counts, first, last, self.clock())
        except BudgetExhausted:
            return True
        return False

    def capture_deadline(self) -> float | None:
        with sqlite3.connect(self.path) as db:
            first = db.execute("SELECT MIN(started) FROM attempts").fetchone()[0]
        return None if first is None else float(first) + CAPTURE_SECONDS

    def check(
        self, counts: dict[str, int], first: float | None, last: float | None, now: float
    ) -> None:
        self.check_counts(counts)
        self.check_time(first, last, now)

    def check_counts(self, counts: dict[str, int]) -> None:
        if counts.get(self.phase, 0) >= CAPS[self.phase]:
            raise BudgetExhausted(f"{self.phase} request budget exhausted")
        if self.phase != "capture" and counts.get("read1", 0) + counts.get("read2", 0) >= 1000:
            raise BudgetExhausted("history request budget exhausted")

    def check_time(self, first: float | None, last: float | None, now: float) -> None:
        if not math.isfinite(now):
            raise BudgetExhausted("invalid clock")
        if last is not None and now < last:
            raise BudgetExhausted("clock moved backwards")
        if first is None and self.phase != "capture":
            raise BudgetExhausted("capture has not started")
        self.check_deadlines(first, now)

    def check_deadlines(self, first: float | None, now: float) -> None:
        if first is None:
            return
        if now >= first + RUN_SECONDS:
            raise BudgetExhausted("run deadline reached")
        if self.phase == "capture" and now >= first + CAPTURE_SECONDS:
            raise BudgetExhausted("capture deadline reached")
