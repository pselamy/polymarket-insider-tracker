"""Offline checks for durable pipeline counters."""

from pathlib import Path

from scripts.e2e_smoke.counters import Counters


def test_counts_survive_a_new_reader(tmp_path: Path) -> None:
    counters = Counters(tmp_path)
    counters.record("trades ingested")
    counters.record("assessments scored")

    result = Counters.summary(tmp_path)

    assert result == {"trades ingested": 1, "assessments scored": 1, "clob refusals": 0}
