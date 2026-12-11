"""The story gate refuses to certify a configuration whose prerequisites are absent."""

from __future__ import annotations

from pathlib import Path

import pytest
from scripts import story_gate

SERVICES = {"RUN_SERVICE_TESTS": "1", "DATABASE_URL": "postgresql+psycopg://x", "REDIS_URL": "r"}


@pytest.mark.parametrize(
    ("config", "environment", "refused"),
    [
        ("hermetic", {}, False),
        ("hermetic", {"RUN_SERVICE_TESTS": "1"}, True),
        ("services", SERVICES, False),
        ("services", {**SERVICES, "RUN_SERVICE_TESTS": "0"}, True),
        ("services", {"RUN_SERVICE_TESTS": "1", "REDIS_URL": "r"}, True),
        ("services", {"RUN_SERVICE_TESTS": "1", "DATABASE_URL": "d"}, True),
    ],
)
def test_prerequisites_fail_closed(config: str, environment: dict[str, str], refused: bool) -> None:
    assert (story_gate.prerequisite_problem(config, environment) is not None) is refused


def test_a_missing_service_configuration_is_a_prerequisite_exit(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    for key in ("RUN_SERVICE_TESTS", "DATABASE_URL", "REDIS_URL"):
        monkeypatch.delenv(key, raising=False)

    assert story_gate.main(["--config", "services"]) == story_gate.PREREQUISITE_EXIT_CODE
    assert "require RUN_SERVICE_TESTS=1" in capsys.readouterr().err


def test_an_unreadable_report_is_a_failure_not_a_crash(tmp_path: Path) -> None:
    report = tmp_path / "report.xml"
    report.write_text("<?***ml redacted", encoding="utf-8")

    assert story_gate.certify_raw_report("hermetic", report) is None
