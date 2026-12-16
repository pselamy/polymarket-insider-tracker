"""Documentation witnesses for the resolved operational surface questions."""

from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]


@pytest.mark.story("OPEN-01.AC-1")
def test_open_01() -> None:
    # Arrange
    expected = (
        "The Python `TradePoller.status` property returns an `IngestionStatus` snapshot; "
        "its attributes are not top-level `/health` JSON keys"
    )

    # Act
    readme = (ROOT / "README.md").read_text()

    # Assert
    assert expected in readme


@pytest.mark.story("OPEN-02.AC-1")
def test_open_02() -> None:
    # Arrange
    path = ROOT / "docs/requirements/EXPOSED-API.md"

    # Act
    inventory = path.read_text()
    row = next(line for line in inventory.splitlines() if line.startswith("| EA-52 |"))

    # Assert
    assert "`components` (including `ingestion`), `streams` (including `trades`)" in row


@pytest.mark.story("OPEN-03.AC-1")
def test_open_03() -> None:
    # Arrange
    path = ROOT / "README.md"

    # Act
    readme = path.read_text()
    ready = next(line for line in readme.splitlines() if line.startswith("- **`/ready`**:"))

    # Assert
    assert 'HTTP 200 `{"ready": true, "components": {...}}`' in ready
