"""Offline checks for durable pipeline counters."""

import sqlite3
from pathlib import Path

import pytest
from scripts.e2e_smoke.counters import Counters


def test_counts_survive_a_new_reader(tmp_path: Path) -> None:
    counters = Counters(tmp_path)
    counters.record("trades ingested")
    counters.record("assessments scored")

    result = Counters.summary(tmp_path)

    assert result == {"trades ingested": 1, "assessments scored": 1, "clob refusals": 0}


def test_counter_failure_is_reported_without_interrupting_processing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    failures: list[str] = []
    counters = Counters(tmp_path, lambda: failures.append("failed"))

    def broken() -> sqlite3.Connection:
        raise sqlite3.OperationalError("unavailable")

    monkeypatch.setattr(counters, "_connect", broken)
    counters.record("assessments scored")

    assert failures == ["failed"]
