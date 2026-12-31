"""GATE-01: the story registry is reconciled with its sources and certifies only executed evidence.

Static reconciliation runs over the real ``specs/story-matrix.json``, the real requirements table
and the real story modules. Certification is exercised through real JUnit XML documents parsed by
the gate's own parser, with one negative control per forbidden result and one positive control.
"""

from __future__ import annotations

import ast
import re
from collections.abc import Callable
from dataclasses import dataclass, replace
from pathlib import Path

import pytest
from scripts._story_registry import (
    Clause,
    ConfigName,
    Matrix,
    Story,
    certify,
    empty_story_tests,
    load_matrix,
    parse_junit,
    reconciliation_problems,
    story_test_functions,
    structural_problems,
    witness_pairs,
)

story = pytest.mark.story
ROOT = Path(__file__).resolve().parents[2]
MATRIX = load_matrix(ROOT / "specs" / "story-matrix.json")
REQUIREMENT_ROW = re.compile(r"^\| (PIT-(?:FR|NFR)-\d{3}) \|", re.MULTILINE)


def story_ids(matrix: Matrix) -> set[str]:
    return {item.id for item in matrix.stories}


def active_clause_ids() -> set[str]:
    return {clause.id for clause in MATRIX.clauses if clause.status == "active"}


@story("GATE-01.AC-1")
def test_the_matrix_registers_every_source_story_and_open_item() -> None:
    blocked = {clause.id.split(".")[0] for clause in MATRIX.clauses if clause.status == "blocked"}

    assert len(MATRIX.audited_source_stories) == 20
    assert set(MATRIX.audited_source_stories) <= story_ids(MATRIX)
    assert set(MATRIX.audited_open_items) == {f"OPEN-{n}" for n in range(1, 6)}
    resolved = {"OPEN-01", "OPEN-02", "OPEN-03"}
    assert set(MATRIX.audited_open_items.values()) <= blocked | resolved
    assert {"OPEN-01.AC-1", "OPEN-02.AC-1", "OPEN-03.AC-1"} <= active_clause_ids()
    assert {clause.id.split(".")[0] for clause in MATRIX.clauses} == story_ids(MATRIX)
    assert structural_problems(MATRIX) == []


def requirement_ids() -> set[str]:
    text = (ROOT / "docs" / "requirements" / "REGISTER.md").read_text(encoding="utf-8")
    return set(REQUIREMENT_ROW.findall(text))


@story("GATE-01.AC-2")
def test_every_requirement_is_reconciled_both_ways() -> None:
    requirements = requirement_ids()

    assert len(requirements) == 205
    assert set(MATRIX.requirement_ids) == requirements
    assert reconciliation_problems(MATRIX, requirements) == []
    assert story_edges() == requirement_edges()


def story_edges() -> set[tuple[str, str]]:
    """Every (story, requirement) edge the stories declare."""
    return {(item.id, r) for item in MATRIX.stories for r in item.requirements}


def requirement_edges() -> set[tuple[str, str]]:
    """Every (story, requirement) edge the requirement reconciliation declares."""
    return {(s, r) for r, stories in MATRIX.reconciliation.items() for s in stories}


def _story(story_id: str) -> Story:
    return next(item for item in MATRIX.stories if item.id == story_id)


def _with_edge(requirement: str, story_id: str) -> Matrix:
    """``MATRIX`` with one extra requirement -> story edge the story does not declare."""
    reconciliation = dict(MATRIX.reconciliation)
    reconciliation[requirement] = (*reconciliation[requirement], story_id)
    return replace(MATRIX, reconciliation=reconciliation)


def _without_story_edge(story_id: str, requirement: str) -> Matrix:
    """``MATRIX`` with ``requirement`` dropped from the reconciliation of ``story_id``."""
    reconciliation = dict(MATRIX.reconciliation)
    reconciliation[requirement] = tuple(s for s in reconciliation[requirement] if s != story_id)
    return replace(MATRIX, reconciliation=reconciliation)


@story("GATE-01.AC-2")
def test_a_one_way_requirement_edge_fails_reconciliation() -> None:
    requirements = requirement_ids()
    assert "PIT-FR-107" not in _story("API-01").requirements

    spurious = reconciliation_problems(_with_edge("PIT-FR-107", "API-01"), requirements)
    dropped = reconciliation_problems(_without_story_edge("API-01", "PIT-FR-054"), requirements)
    unknown = reconciliation_problems(MATRIX, {*requirements, "PIT-FR-999"})

    assert spurious == ["PIT-FR-107 -> API-01: not mirrored by API-01"]
    assert dropped == ["API-01 -> PIT-FR-054: not mirrored by PIT-FR-054"]
    assert unknown == ["requirement PIT-FR-999 is not reconciled"]


def _marker_clauses(decorator: ast.expr) -> list[str]:
    if not isinstance(decorator, ast.Call):
        return []
    if ast.unparse(decorator.func) not in ("story", "pytest.mark.story"):
        return []
    return [str(arg.value) for arg in decorator.args if isinstance(arg, ast.Constant)]


def _marked(function: ast.FunctionDef | ast.AsyncFunctionDef) -> set[str]:
    return {
        clause for decorator in function.decorator_list for clause in _marker_clauses(decorator)
    }


def marked_story_tests() -> dict[str, set[str]]:
    """``tests/stories/<module>::<test>`` → the clauses its ``story`` markers name."""
    modules = sorted((ROOT / "tests" / "stories").glob("test_*.py"))
    return {
        f"{path.relative_to(ROOT).as_posix()}::{name}": _marked(function)
        for path in modules
        for name, function in story_test_functions(path)
    }


def _grouped(pairs: list[tuple[str, str]]) -> dict[str, set[str]]:
    grouped: dict[str, set[str]] = {}
    for test_id, clause_id in pairs:
        grouped.setdefault(test_id, set()).add(clause_id)
    return grouped


def story_witnesses() -> dict[str, set[str]]:
    pairs = [(w.test_id, c.id) for c, w in witness_pairs(MATRIX)]
    return _grouped([pair for pair in pairs if pair[0].startswith("tests/stories/")])


@story("GATE-01.AC-3")
def test_witnesses_and_markers_agree_with_the_collected_story_tests() -> None:
    marked = marked_story_tests()

    assert all(marked.values()), [test for test, clauses in marked.items() if not clauses]
    assert marked == story_witnesses()
    assert empty_story_tests(ROOT) == []


@dataclass(frozen=True)
class Case:
    """One synthetic JUnit test case."""

    test_id: str
    clauses: tuple[str, ...]
    config: str
    outcome: str = "passed"

    def xml(self) -> str:
        module, _, name = self.test_id.partition("::")
        classname = module.removesuffix(".py").replace("/", ".")
        properties = "".join(f'<property name="story_clause" value="{c}"/>' for c in self.clauses)
        properties += f'<property name="story_config" value="{self.config}"/>'
        body = {"passed": "", "skipped": "<skipped/>", "xfail": '<skipped type="pytest.xfail"/>'}
        child = body.get(self.outcome, f"<{self.outcome}/>")
        return (
            f'<testcase classname="{classname}" name="{name}">'
            f"<properties>{properties}</properties>{child}</testcase>"
        )


def passing_cases(config: ConfigName) -> list[Case]:
    """One passing case per witness required in ``config``, binding all its clauses."""
    pairs = [(w.test_id, c.id) for c, w in witness_pairs(MATRIX) if config in w.required_configs]
    grouped = _grouped(pairs)
    return [Case(test_id, tuple(sorted(clauses)), config) for test_id, clauses in grouped.items()]


def certified(
    tmp_path: Path,
    cases: list[Case],
    config: ConfigName = "hermetic",
    collected: list[str] | None = None,
) -> list[str]:
    """Certify ``cases`` against ``collected`` (default: exactly the cases' own node IDs)."""
    report = tmp_path / "junit.xml"
    body = "".join(case.xml() for case in cases)
    report.write_text(
        f'<testsuites><testsuite tests="{len(cases)}">{body}</testsuite></testsuites>'
    )
    inventory = [case.test_id for case in cases] if collected is None else collected
    result = certify(MATRIX, parse_junit(report, ROOT), config, ROOT, inventory)
    return result.problems


LIVE = "tests/stories/test_api_http.py::test_live_answers_while_the_pipeline_runs"


def _replace(cases: list[Case], replacement: Case) -> list[Case]:
    return [replacement if case.test_id == replacement.test_id else case for case in cases]


Mutation = Callable[[list[Case]], list[Case]]
NEGATIVE_CONTROLS: dict[str, tuple[Mutation, str]] = {
    "skip": (
        lambda cases: _replace(cases, Case(LIVE, ("API-01.AC-1",), "hermetic", "skipped")),
        "skipped or xfail",
    ),
    "xfail": (
        lambda cases: _replace(cases, Case(LIVE, ("API-01.AC-1",), "hermetic", "xfail")),
        "skipped or xfail",
    ),
    "failure": (
        lambda cases: _replace(cases, Case(LIVE, ("API-01.AC-1",), "hermetic", "failure")),
        "failure",
    ),
    "error": (
        lambda cases: _replace(cases, Case(LIVE, ("API-01.AC-1",), "hermetic", "error")),
        "error",
    ),
    "orphan": (
        lambda cases: [*cases, Case("tests/stories/test_api_http.py::test_orphan", (), "hermetic")],
        "orphan story test",
    ),
    "unknown-clause": (
        lambda cases: _replace(cases, Case(LIVE, ("API-01.AC-1", "API-99.AC-1"), "hermetic")),
        "API-99.AC-1",
    ),
    "unbound-clause": (
        lambda cases: _replace(cases, Case(LIVE, (), "hermetic")),
        "orphan story test",
    ),
    "missing-witness": (
        lambda cases: [case for case in cases if case.test_id != LIVE],
        "did not execute and pass",
    ),
}


@story("GATE-01.AC-4")
@pytest.mark.parametrize("control", sorted(NEGATIVE_CONTROLS))
def test_certification_fails_closed_on_every_forbidden_result(tmp_path: Path, control: str) -> None:
    mutate, expected = NEGATIVE_CONTROLS[control]

    problems = certified(tmp_path, mutate(passing_cases("hermetic")))

    assert any(expected in problem for problem in problems), problems


@story("GATE-01.AC-4")
def test_certification_rejects_hermetic_results_offered_as_service_evidence(tmp_path: Path) -> None:
    offered = [Case(case.test_id, case.clauses, "hermetic") for case in passing_cases("services")]

    problems = certified(tmp_path, offered, "services")

    assert any("not the certified 'services' configuration" in p for p in problems), problems


@story("GATE-01.AC-4")
def test_certification_rejects_an_empty_story_test_and_an_ownerless_blocked_clause(
    tmp_path: Path,
) -> None:
    stories_dir = tmp_path / "tests" / "stories"
    stories_dir.mkdir(parents=True)
    (stories_dir / "test_empty.py").write_text("def test_nothing() -> None:\n    pass\n")
    ownerless = Clause("OPEN-99.AC-1", "x", "blocked", (), None, None)
    blocked = Matrix((*MATRIX.clauses, ownerless))

    assert empty_story_tests(tmp_path) == [
        "tests/stories/test_empty.py::test_nothing: empty story test (no assertion)"
    ]
    assert "OPEN-99.AC-1: a blocked clause needs an owner and a target_date" in structural_problems(
        blocked
    )


EMPTY_TEST_SOURCES: dict[str, tuple[str, list[str]]] = {
    "class-method-pass": (
        "class TestShape:\n    def test_empty(self):\n        pass\n",
        ["TestShape::test_empty"],
    ),
    "nested-helper-assert": (
        "def test_helper():\n    def check():\n        assert True\n",
        ["test_helper"],
    ),
    "nested-class-assert": (
        "def test_inner():\n    class Inner:\n        assert True\n",
        ["test_inner"],
    ),
    "uncalled-raises-attribute": (
        "import pytest\ndef test_attr(obj):\n    obj.raises\n    pytest.raises\n",
        ["test_attr"],
    ),
    "foreign-raises-call": (
        "def test_foreign(obj):\n    obj.raises(ValueError)\n",
        ["test_foreign"],
    ),
    "if-false-assert": ("def test_dead():\n    if False:\n        assert True\n", ["test_dead"]),
    "assert-after-return": (
        "def test_late():\n    return\n    assert True\n",
        ["test_late"],
    ),
    "lambda-raises": (
        "import pytest\ndef test_lazy():\n    later = lambda: pytest.raises(ValueError)\n",
        ["test_lazy"],
    ),
    "real-assertions": (
        "import pytest\nfrom pytest import raises\n"
        "def test_raises():\n    with pytest.raises(ValueError):\n        int('x')\n"
        "def test_bare_raises():\n    with raises(ValueError):\n        int('x')\n"
        "class TestShape:\n    def test_method(self):\n        assert 1\n"
        "def test_branch(flag):\n    if flag:\n        assert flag\n"
        "def test_else():\n    if False:\n        pass\n    else:\n        assert True\n",
        [],
    ),
}


@story("GATE-01.AC-4")
@pytest.mark.parametrize("shape", sorted(EMPTY_TEST_SOURCES))
def test_only_a_reachable_assertion_makes_a_story_test_non_empty(
    tmp_path: Path, shape: str
) -> None:
    source, empty = EMPTY_TEST_SOURCES[shape]
    stories_dir = tmp_path / "tests" / "stories"
    stories_dir.mkdir(parents=True)
    (stories_dir / "test_shape.py").write_text(source)

    assert empty_story_tests(tmp_path) == [
        f"tests/stories/test_shape.py::{name}: empty story test (no assertion)" for name in empty
    ]


SIGNAL_WITNESS = (
    "tests/stories/test_cli_lifecycle.py::"
    "test_a_signal_stops_the_running_cli_cleanly_and_releases_its_port"
)


def parameterized_cases(config: ConfigName, params: tuple[str, ...]) -> list[Case]:
    """The passing cases with the signal witness split into its collected parameter cases."""
    cases = passing_cases(config)
    signal = next(case for case in cases if case.test_id == SIGNAL_WITNESS)
    split = [Case(f"{SIGNAL_WITNESS}[{p}]", signal.clauses, config) for p in params]
    return [case for case in cases if case.test_id != SIGNAL_WITNESS] + split


@story("GATE-01.AC-6")
def test_every_collected_parameter_case_must_execute_and_pass(tmp_path: Path) -> None:
    complete = parameterized_cases("hermetic", ("sigterm", "sigint"))
    inventory = [case.test_id for case in complete]
    deselected = [case for case in complete if not case.test_id.endswith("[sigint]")]

    problems = certified(tmp_path, deselected, collected=inventory)

    assert certified(tmp_path, complete, collected=inventory) == []
    assert (
        f"{SIGNAL_WITNESS}[sigint]: collected but not executed (deselected or omitted)" in problems
    )
    assert any(f"{SIGNAL_WITNESS}[sigint] did not execute and pass" in p for p in problems)
    assert any(f"collected {len(inventory)} but executed {len(deselected)}" in p for p in problems)


@story("GATE-01.AC-6")
def test_a_failed_parameter_case_is_not_hidden_by_a_passing_sibling(tmp_path: Path) -> None:
    complete = parameterized_cases("hermetic", ("sigterm", "sigint"))
    failing = Case(f"{SIGNAL_WITNESS}[sigint]", complete[-1].clauses, "hermetic", "failure")
    cases = [*complete[:-1], failing]

    problems = certified(tmp_path, cases, collected=[case.test_id for case in complete])

    assert f"{SIGNAL_WITNESS}[sigint]: failure" in problems
    assert any(f"{SIGNAL_WITNESS}[sigint] did not execute and pass" in p for p in problems)


@story("GATE-01.AC-5")
def test_a_fully_passing_run_certifies_and_reports_blocked_clauses(tmp_path: Path) -> None:
    report = tmp_path / "junit.xml"
    cases = passing_cases("hermetic")
    report.write_text(
        "<testsuites><testsuite>" + "".join(c.xml() for c in cases) + "</testsuite></testsuites>"
    )

    result = certify(
        MATRIX, parse_junit(report, ROOT), "hermetic", ROOT, [c.test_id for c in cases]
    )

    inactive = [clause for clause in MATRIX.clauses if clause.status != "active"]
    assert result.problems == []
    assert result.collected == result.executed == len(cases)
    assert len(result.blocked) == len(inactive) > 0
    assert all(line.startswith("BLOCKED ") for line in result.blocked)
