"""Invented catalog and fixed state directory for offline replay tests."""

import json
from datetime import UTC, datetime
from pathlib import Path

import pytest
from scripts.pit455 import budget, protocol
from scripts.pit455.cli import Study
from scripts.pit455.protocol import Seal, parse_seal

CONDITION = "0x" + "ab" * 32


def market(
    condition: str, question: str, event: str, *, related: bool = False
) -> dict[str, str | bool]:
    return {
        "condition_id": condition,
        "question": question,
        "event_slug": event,
        "protocol_version": "v1",
        "us_cuba_related": related,
        "deadline_utc": "2026-12-31T23:59:59+00:00",
        "turnover_usd": "1000",
        "yes_token": "123",
        "no_token": "456",
    }


@pytest.fixture
def candidates() -> list[dict[str, str | bool]]:
    return [
        market(f"0x{index:064x}", f"Invented control {index}", f"synthetic-{index}")
        for index in range(1, 6)
    ]


@pytest.fixture
def catalog(candidates: list[dict[str, str | bool]]) -> dict[str, object]:
    return {
        "snapshot_provenance": "Invented catalog",
        "as_of_utc": datetime.fromtimestamp(protocol.START, UTC).isoformat(),
        "target": market(CONDITION, "Invented Cuba target", "synthetic-cuba", related=True),
        "candidates": candidates,
        "controls": [
            {"condition_id": entry["condition_id"], "label": "no_identified_event"}
            for entry in candidates
        ],
    }


@pytest.fixture
def seal(catalog: dict[str, object]) -> Seal:
    return parse_seal(json.dumps(catalog).encode())


@pytest.fixture
def job(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Study:
    folder = tmp_path / "capture"
    monkeypatch.setattr(budget, "capture_root", lambda: folder)
    return Study(folder, CONDITION, protocol.START, protocol.END)
