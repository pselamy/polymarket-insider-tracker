"""Summarize durable reservations after a worker exits."""

from __future__ import annotations

import json
from pathlib import Path

from scripts.e2e_smoke.journal import Journal
from scripts.e2e_smoke.policy import CAPS


def _outcome(record: dict[str, object]) -> str:
    if record.get("error") == "interrupted":
        return "interrupted reservations"
    if "error" in record:
        return "failed attempts"
    return "completed responses"


def request_summary(directory: Path) -> dict[str, dict[str, int]]:
    """Export and classify reservations, including interrupted requests."""
    Journal.export(directory)
    totals = {
        name: {
            "reservations": 0,
            "completed responses": 0,
            "failed attempts": 0,
            "interrupted reservations": 0,
        }
        for name in CAPS
    }
    for line in (directory / "attempts.jsonl").read_text(encoding="utf-8").splitlines():
        record = json.loads(line)
        counts = totals[record["destination"]]
        counts["reservations"] += 1
        counts[_outcome(record)] += 1
    return totals
