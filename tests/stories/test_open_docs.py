"""Documentation witnesses for the resolved operational surface questions."""

from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]


@pytest.mark.story("OPEN-01.AC-1")
def test_open_01() -> None:
    readme = (ROOT / "README.md").read_text()
    expected = (
        "The Python `TradePoller.status` property returns an `IngestionStatus` snapshot; "
        "its attributes are not top-level `/health` JSON keys"
    )

    assert expected in readme


@pytest.mark.story("OPEN-02.AC-1")
def test_open_02() -> None:
    inventory = (ROOT / "docs/requirements/EXPOSED-API.md").read_text()
    row = next(line for line in inventory.splitlines() if line.startswith("| EA-52 |"))

    assert "`components` (including `ingestion`), `streams` (including `trades`)" in row


@pytest.mark.story("OPEN-03.AC-1")
def test_open_03() -> None:
    readme = (ROOT / "README.md").read_text()
    ready = next(line for line in readme.splitlines() if line.startswith("- **`/ready`**:"))

    assert 'HTTP 200 `{"ready": true, "components": {...}}`' in ready
