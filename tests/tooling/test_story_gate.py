"""The story gate refuses to certify a configuration whose prerequisites are absent."""

from __future__ import annotations

from pathlib import Path

import pytest
from scripts import story_gate
from scripts._story_registry import parse_collection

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

    assert story_gate.certify_raw_report("hermetic", report, []) is None


@pytest.mark.parametrize(
    "addopts",
    [
        "-k 'not sigint'",
        "-knot",
        "-m 'not slow'",
        "--deselect tests/stories/test_cli_lifecycle.py::x[sigint]",
        "--deselect=tests/stories/test_cli_lifecycle.py::x[sigint]",
        "-x",
        "--lf",
        "-o python_functions=nothing",
        "-p no:junitxml",
        "--maxfail=1",
        "'unbalanced",
    ],
)
def test_a_selecting_pytest_addopts_fails_the_gate_before_any_run(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], addopts: str
) -> None:
    monkeypatch.setenv("PYTEST_ADDOPTS", addopts)
    monkeypatch.delenv("RUN_SERVICE_TESTS", raising=False)
    monkeypatch.setattr(story_gate, "certify_run", _never_runs)

    assert story_gate.main(["--config", "hermetic"]) == story_gate.SELECTION_EXIT_CODE == 1
    assert "PYTEST_ADDOPTS" in capsys.readouterr().err


def _never_runs(config: str, junit_dir: Path) -> int:
    raise AssertionError(f"the gate ran {config} into {junit_dir} despite a selection override")


@pytest.mark.parametrize("addopts", ["", "-v", "--tb=short -q", "-W error::DeprecationWarning"])
def test_a_non_selecting_pytest_addopts_is_allowed_but_never_inherited(addopts: str) -> None:
    environment = {"PYTEST_ADDOPTS": addopts, "PYTEST_PLUGINS": "evil", "PATH": "/bin"}

    assert story_gate.selection_override_problem(environment) is None
    assert story_gate.child_environment(environment) == {"PATH": "/bin"}


def test_the_collection_inventory_keeps_full_parameterized_node_ids() -> None:
    output = (
        "tests/stories/test_cli_lifecycle.py::test_signal[sigterm]\n"
        "tests/stories/test_cli_lifecycle.py::test_signal[sigint]\n"
        "tests/test_main.py::TestRun::test_code[True-0-1]\n"
        "\n3 tests collected in 0.10s\n"
    )

    assert parse_collection(output) == [
        "tests/stories/test_cli_lifecycle.py::test_signal[sigterm]",
        "tests/stories/test_cli_lifecycle.py::test_signal[sigint]",
        "tests/test_main.py::TestRun::test_code[True-0-1]",
    ]
