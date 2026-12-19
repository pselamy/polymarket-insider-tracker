"""Summarize durable reservations after a worker exits."""

from __future__ import annotations

import json
from pathlib import Path

from scripts.e2e_smoke.journal import Journal
from scripts.e2e_smoke.policy import CAPS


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
        if record.get("error") == "interrupted":
            counts["interrupted reservations"] += 1
        elif "error" in record:
            counts["failed attempts"] += 1
        else:
            counts["completed responses"] += 1
    return totals
