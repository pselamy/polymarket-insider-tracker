"""Offline checks for durable pipeline counters."""

import sqlite3
from pathlib import Path

import pytest
from scripts.e2e_smoke.counters import Counters


def test_counts_survive_a_new_reader(tmp_path: Path) -> None:
    # Arrange
    counters = Counters(tmp_path)
    counters.record("trades ingested")
    counters.record("assessments scored")

    # Act
    result = Counters.summary(tmp_path)

    # Assert
    assert result == {
        "trades ingested": 1,
        "assessments scored": 1,
        "clob refusals": 0,
        "detector failure rows persisted": 0,
        "assessments above threshold": 0,
        "alerts duplicate": 0,
    }


def test_counter_failure_is_reported_without_interrupting_processing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Arrange
    failures: list[str] = []
    counters = Counters(tmp_path, lambda: failures.append("failed"))

    def broken() -> sqlite3.Connection:
        raise sqlite3.OperationalError("unavailable")

    monkeypatch.setattr(counters, "_connect", broken)
    # Act
    counters.record("assessments scored")

    # Assert
    assert failures == ["failed"]
