"""Invented catalog and fixed state directory for offline replay tests."""

import json
from pathlib import Path

import pytest
from scripts.pit455 import budget, protocol
from scripts.pit455.cli import Study
from scripts.pit455.protocol import Seal, parse_seal

CONDITION = "0x" + "ab" * 32


def market(condition: str, question: str, event: str) -> dict[str, str | int]:
    return {
        "condition_id": condition,
        "question": question,
        "event_slug": event,
        "protocol_version": "v1",
        "topic_tag_id": 123,
        "deadline_utc": "2026-12-31T23:59:59+00:00",
        "yes_token": "123",
        "no_token": "456",
    }


@pytest.fixture
def candidates() -> list[dict[str, str | int]]:
    return [
        market(f"0x{index:064x}", f"Invented control {index}", f"synthetic-{index}")
        for index in range(1, 6)
    ]


@pytest.fixture
def catalog(candidates: list[dict[str, str | int]]) -> dict[str, object]:
    return {
        "catalog_provenance": "Invented catalog",
        "target": market(CONDITION, protocol.TARGET_QUESTION, "synthetic-cuba"),
        "candidates": candidates,
        "controls": [f"0x{index:064x}" for index in (1, 5, 2, 3, 4)],
    }


@pytest.fixture
def seal(catalog: dict[str, object]) -> Seal:
    return parse_seal(json.dumps(catalog).encode())


@pytest.fixture
def job(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Study:
    folder = tmp_path / "capture"
    monkeypatch.setattr(budget, "capture_root", lambda: folder)
    return Study(folder, CONDITION, protocol.START, protocol.END)
