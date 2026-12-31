"""Keep documented configuration errors aligned with CLI output."""

import os
import subprocess
import sys
from pathlib import Path

import pytest


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("DETECTOR_DEDUP_WINDOW_SECONDS", "0"),
        ("DETECTOR_SIZE_VOLUME_THRESHOLD", "0"),
        ("DETECTOR_SIZE_VOLUME_THRESHOLD", "nan"),
    ],
)
@pytest.mark.parametrize("args", [(), ("--config-check",)])
@pytest.mark.parametrize("document", ["docs/configuration.md", ".env.example"])
def test_documented_validation_message_matches_cli(
    tmp_path: Path, field: str, value: str, args: tuple[str, ...], document: str
) -> None:
    # Arrange
    root = Path(__file__).resolve().parents[1]
    documented = (root / document).read_text()
    env = {**os.environ, "DATABASE_URL": "postgresql+psycopg://test:test@localhost/test"}
    env[field] = value
    message = f"{field}: has an invalid value"

    # Act
    result = subprocess.run(
        [sys.executable, "-m", "polymarket_insider_tracker", *args],
        cwd=tmp_path,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )

    # Assert
    assert all(message in text for text in (documented, result.stderr))
