"""GATE-01: the story registry is reconciled with its sources and certifies only executed evidence.

Static reconciliation runs over the real ``specs/story-matrix.json``, the real requirements table
and the real story modules. Certification is exercised through real JUnit XML documents parsed by
the gate's own parser, with one negative control per forbidden result and one positive control.
"""

from __future__ import annotations

import ast
import re
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

import pytest
from scripts._story_registry import (
    Clause,
    ConfigName,
    Matrix,
    certify,
    empty_story_tests,
    load_matrix,
    module_test_functions,
    parse_junit,
    structural_problems,
    witness_pairs,
)

story = pytest.mark.story
ROOT = Path(__file__).resolve().parents[2]
MATRIX = load_matrix(ROOT / "specs" / "story-matrix.json")
REQUIREMENT_ROW = re.compile(r"^\| ((?:FR|NFR)-\d{2}) \|", re.MULTILINE)


def story_ids(matrix: Matrix) -> set[str]:
    return {item.id for item in matrix.stories}


@story("GATE-01.AC-1")
def test_the_matrix_registers_every_source_story_and_open_item() -> None:
    blocked = {clause.id.split(".")[0] for clause in MATRIX.clauses if clause.status == "blocked"}

    assert len(MATRIX.audited_source_stories) == 20
    assert set(MATRIX.audited_source_stories) <= story_ids(MATRIX)
    assert set(MATRIX.audited_open_items) == {f"OPEN-{n}" for n in range(1, 6)}
    assert set(MATRIX.audited_open_items.values()) <= blocked
    assert {clause.id.split(".")[0] for clause in MATRIX.clauses} == story_ids(MATRIX)
    assert structural_problems(MATRIX) == []


def requirement_ids() -> set[str]:
    text = (ROOT / "docs" / "requirements" / "REQUIREMENTS.md").read_text(encoding="utf-8")
    return set(REQUIREMENT_ROW.findall(text))


@story("GATE-01.AC-2")
def test_every_requirement_is_reconciled_both_ways() -> None:
    requirements = requirement_ids()
    mapped = {story_id for stories in MATRIX.reconciliation.values() for story_id in stories}

    assert len(requirements) == 54
    assert set(MATRIX.requirement_ids) == requirements
    assert mapped <= story_ids(MATRIX)
    for item in MATRIX.stories:
        assert set(item.requirements) <= requirements, item.id
        assert all(item.id in MATRIX.reconciliation[r] for r in item.requirements), item.id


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
        f"{path.relative_to(ROOT).as_posix()}::{function.name}": _marked(function)
        for path in modules
        for function in module_test_functions(path)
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


def certified(tmp_path: Path, cases: list[Case], config: ConfigName = "hermetic") -> list[str]:
    report = tmp_path / "junit.xml"
    body = "".join(case.xml() for case in cases)
    report.write_text(
        f'<testsuites><testsuite tests="{len(cases)}">{body}</testsuite></testsuites>'
    )
    result = certify(MATRIX, parse_junit(report, ROOT), config, ROOT)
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


@story("GATE-01.AC-5")
def test_a_fully_passing_run_certifies_and_reports_blocked_clauses(tmp_path: Path) -> None:
    report = tmp_path / "junit.xml"
    cases = passing_cases("hermetic")
    report.write_text(
        "<testsuites><testsuite>" + "".join(c.xml() for c in cases) + "</testsuite></testsuites>"
    )

    result = certify(MATRIX, parse_junit(report, ROOT), "hermetic", ROOT)

    inactive = [clause for clause in MATRIX.clauses if clause.status != "active"]
    assert result.problems == []
    assert result.collected == result.executed == len(cases)
    assert len(result.blocked) == len(inactive) > 0
    assert all(line.startswith("BLOCKED ") for line in result.blocked)
