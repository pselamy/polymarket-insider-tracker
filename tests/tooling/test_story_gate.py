"""The story gate refuses to certify a configuration whose prerequisites are absent."""

from __future__ import annotations

import ast
import inspect
import textwrap
from pathlib import Path

import pytest
from scripts import story_gate
from scripts._story_registry import TestFunction, is_empty_test, parse_collection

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


def _only_test(source: str) -> TestFunction:
    function = ast.parse(source).body[-1]
    assert isinstance(function, ast.FunctionDef | ast.AsyncFunctionDef)
    return function


STATICALLY_DEAD_ASSERTIONS = {
    "bare-raises": "def test_x():\n    pytest.raises(ValueError)\n",
    "bare-raises-match": "def test_x():\n    raises(ValueError, match='bad')\n",
    "bare-raises-comprehension": "def test_x():\n    [pytest.raises(ValueError) for x in range(1)]\n",
    "for-in-empty-list": "def test_x():\n    for x in []:\n        assert x\n",
    "for-in-empty-tuple": "def test_x():\n    for x in ():\n        assert x\n",
    "for-in-empty-str": "def test_x():\n    for x in '':\n        assert x\n",
    "for-in-empty-dict": "def test_x():\n    for x in {}:\n        assert x\n",
    "for-in-set-call": "def test_x():\n    for x in set():\n        assert x\n",
    "async-for-in-empty": "async def test_x(s):\n    async for x in []:\n        assert x\n",
    "false-and-raises": "from pytest import raises\ndef test_x():\n    False and raises(ValueError, fn)\n",
    "true-or-raises": "import pytest\ndef test_x():\n    True or pytest.raises(ValueError, fn)\n",
    "nested-false-and": "from pytest import raises\ndef test_x(a):\n    a or (0 and raises(E, fn))\n",
    "with-false-and": "from pytest import raises\ndef test_x():\n    with False and raises(E, fn):\n        pass\n",
    "while-false": "def test_x():\n    while False:\n        assert True\n",
    "if-empty-list": "def test_x():\n    if []:\n        assert True\n",
    "if-not-true": "def test_x():\n    if not True:\n        assert True\n",
    "dead-ifexp-arm": "from pytest import raises\ndef test_x():\n    raises(E, fn) if False else None\n",
    "lazy-generator": "import pytest\ndef test_x():\n    (pytest.raises(ValueError, fn) for x in [1])\n",
    "false-filter": "import pytest\ndef test_x():\n    [pytest.raises(ValueError, fn) for x in [1] if False]\n",
    "false-and-filter": "def test_x():\n    {raises(E, fn) for x in [1] if False and x}\n",
    "later-empty": "def test_x():\n    {x: raises(E, fn) for x in [1] for y in range(0)}\n",
    "range-equal": "def test_x():\n    [raises(E, fn) for x in range(1, 1)]\n",
    "range-descending": "def test_x():\n    [raises(E, fn) for x in range(5, 1)]\n",
    "range-negative-step": "def test_x():\n    [raises(E, fn) for x in range(1, 5, -1)]\n",
    "range-false": "def test_x():\n    [pytest.raises(ValueError, int, 'bad') for x in range(False)]\n",
    "range-equal-bools": "def test_x():\n    [pytest.raises(ValueError, int, 'bad') for x in range(True, True)]\n",
    "range-zero": "def test_x():\n    [raises(E, fn) for x in range(0)]\n",
    "range-zero-step": "def test_x():\n    [raises(E, fn) for x in range(1, 5, 0)]\n",
    "empty-list-call": "def test_x():\n    [raises(E, fn) for x in list()]\n",
    "empty-tuple-call": "def test_x():\n    [raises(E, fn) for x in tuple()]\n",
    "empty-set-call": "def test_x():\n    [raises(E, fn) for x in set()]\n",
    "empty-frozenset-call": "def test_x():\n    [raises(E, fn) for x in frozenset()]\n",
    "empty-dict-call": "def test_x():\n    [raises(E, fn) for x in dict()]\n",
    "empty-bytes-call": "def test_x():\n    [raises(E, fn) for x in bytes()]\n",
    "empty-str-call": "def test_x():\n    [raises(E, fn) for x in str()]\n",
    "empty-bytearray-call": "def test_x():\n    [raises(E, fn) for x in bytearray()]\n",
    "later-false": "def test_x():\n    [raises(E, fn) for x in [1] for y in [1] if 0]\n",
    "empty-comprehension": "from pytest import raises\ndef test_x():\n    [raises(E, fn) for e in []]\n",
}


@pytest.mark.parametrize("shape", sorted(STATICALLY_DEAD_ASSERTIONS))
def test_a_statically_dead_assertion_leaves_the_test_empty(shape: str) -> None:
    assert is_empty_test(_only_test(STATICALLY_DEAD_ASSERTIONS[shape])) is True


def _live_range_positive() -> list[pytest.ExceptionInfo[ValueError]]:
    return [pytest.raises(ValueError, int, "bad") for _ in range(+1, 2)]


def _live_range_negative() -> list[pytest.ExceptionInfo[ValueError]]:
    return [pytest.raises(ValueError, int, "bad") for _ in range(3, 1, -1)]


def _live_range_bool() -> list[pytest.ExceptionInfo[ValueError]]:
    return [pytest.raises(ValueError, int, "bad") for _ in range(True)]


LIVE_RANGE_CONTROLS = {
    "range-positive": _live_range_positive,
    "range-negative": _live_range_negative,
    "range-bool": _live_range_bool,
}


LIVE_ASSERTIONS = {
    "with-raises": "def test_x():\n    with pytest.raises(ValueError):\n        raise ValueError\n",
    "async-with-raises": "async def test_x():\n    async with raises(ValueError):\n        raise ValueError\n",
    "callable-raises": "def test_x():\n    pytest.raises(ValueError, fn)\n",
    "for-in-dynamic": "def test_x(items):\n    for x in items:\n        assert x\n",
    "for-in-literal": "def test_x():\n    for x in [1]:\n        assert x\n",
    "for-else-empty": "def test_x():\n    for x in []:\n        pass\n    else:\n        assert True\n",
    "dynamic-and-raises": "from pytest import raises\ndef test_x(a):\n    a and raises(E, fn)\n",
    "true-and-raises": "from pytest import raises\ndef test_x():\n    True and raises(E, fn)\n",
    "false-or-raises": "from pytest import raises\ndef test_x():\n    False or raises(E, fn)\n",
    "while-false-else": "def test_x():\n    while False:\n        pass\n    else:\n        assert True\n",
    "live-ifexp-arm": "from pytest import raises\ndef test_x():\n    None if False else raises(E, fn)\n",
    **{name: textwrap.dedent(inspect.getsource(fn)) for name, fn in LIVE_RANGE_CONTROLS.items()},
    "comprehension": "from pytest import raises\ndef test_x(es):\n    [raises(e, fn) for e in es]\n",
}


@pytest.mark.parametrize("shape", sorted(LIVE_ASSERTIONS))
def test_a_reachable_assertion_keeps_the_test_non_empty(shape: str) -> None:
    assert is_empty_test(_only_test(LIVE_ASSERTIONS[shape])) is False


@pytest.mark.parametrize("shape", ["range-positive", "range-negative", "range-bool"])
def test_nonempty_range_controls_execute(shape: str) -> None:
    results = LIVE_RANGE_CONTROLS[shape]()
    assert results
    assert all(isinstance(result, pytest.ExceptionInfo) for result in results)
