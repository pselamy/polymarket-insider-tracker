"""The story registry (``specs/story-matrix.json``) and its fail-closed certification rules.

A clause is certified only from **executed** JUnit results: every witness of an ``active`` clause
must have run and passed in the configuration being certified, every story test must bind the
clauses it claims through ``story_clause`` properties, and the run fails on any skip, ``xfail``,
failure, error, empty story test, orphan story test, unknown clause, or a configuration mismatch.
``blocked`` and ``gap`` clauses never count as green: each must name an owner and a target date
and is reported visibly as ``BLOCKED``.
"""

from __future__ import annotations

import ast
import json
import re
import xml.etree.ElementTree as ElementTree
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Literal, cast

ConfigName = Literal["hermetic", "services"]
CONFIGS: tuple[ConfigName, ...] = ("hermetic", "services")
STATUSES = ("active", "blocked", "gap")
LAYERS = ("api", "pipeline", "cli", "services", "nfr")
CLAUSE_PATTERN = re.compile(r"^[A-Z]+-\d{2}\.AC-\d+$")
CONFIG_MODES = (
    "production-assembly",
    "subprocess-real-clock",
    "hand-wired-pipeline",
    "in-process-stand-in",
    "route",
)
STORY_ROOT = "tests/stories"
CLAUSE_PROPERTY = "story_clause"
CONFIG_PROPERTY = "story_config"
_SKIPPED_OUTCOMES = ("skipped",)
_FAILED_OUTCOMES = ("failure", "error")


@dataclass(frozen=True)
class Witness:
    layer: str
    test_id: str
    required_configs: tuple[str, ...]
    config_mode: str
    assertion_summary: str


@dataclass(frozen=True)
class Clause:
    id: str
    statement: str
    status: str
    witnesses: tuple[Witness, ...]
    owner: str | None
    target_date: str | None


@dataclass(frozen=True)
class Story:
    id: str
    requirements: tuple[str, ...]


@dataclass(frozen=True)
class Matrix:
    clauses: tuple[Clause, ...]
    stories: tuple[Story, ...] = ()
    reconciliation: Mapping[str, tuple[str, ...]] = field(
        default_factory=dict[str, tuple[str, ...]]
    )
    audited_source_stories: tuple[str, ...] = ()
    audited_open_items: Mapping[str, str] = field(default_factory=dict[str, str])

    @property
    def requirement_ids(self) -> tuple[str, ...]:
        return tuple(self.reconciliation)

    def clause(self, clause_id: str) -> Clause | None:
        return next((clause for clause in self.clauses if clause.id == clause_id), None)


@dataclass(frozen=True)
class Executed:
    """One JUnit test case as a bare test ID with its outcome and recorded properties."""

    test_id: str
    outcome: str
    clauses: tuple[str, ...]
    config: str | None


@dataclass
class Certification:
    problems: list[str] = field(default_factory=list[str])
    blocked: list[str] = field(default_factory=list[str])
    collected: int = 0
    executed: int = 0
    certified: int = 0

    @property
    def passed(self) -> bool:
        return not self.problems


def _object(value: object, where: str) -> dict[str, object]:
    if not isinstance(value, dict):
        raise ValueError(f"{where} must be an object")
    return cast(dict[str, object], value)


def _list(value: object, where: str) -> list[object]:
    if not isinstance(value, list):
        raise ValueError(f"{where} must be a list")
    return cast(list[object], value)


def _text(value: object, where: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{where} must be a non-empty string")
    return value


def _optional_text(data: Mapping[str, object], key: str) -> str | None:
    value = data.get(key)
    return value if isinstance(value, str) and value.strip() else None


def _witness(value: object) -> Witness:
    data = _object(value, "witness")
    configs = tuple(
        _text(item, "required_configs[]")
        for item in _list(data.get("required_configs"), "required_configs")
    )
    return Witness(
        layer=_text(data.get("layer"), "layer"),
        test_id=_text(data.get("test_id"), "test_id"),
        required_configs=configs,
        config_mode=_text(data.get("config_mode"), "config_mode"),
        assertion_summary=_text(data.get("assertion_summary"), "assertion_summary"),
    )


def _clause(value: object) -> Clause:
    data = _object(value, "clause")
    witnesses = tuple(_witness(item) for item in _list(data.get("witnesses", []), "witnesses"))
    return Clause(
        id=_text(data.get("id"), "clause id"),
        statement=_text(data.get("statement"), "statement"),
        status=_text(data.get("status"), "status"),
        witnesses=witnesses,
        owner=_optional_text(data, "owner"),
        target_date=_optional_text(data, "target_date"),
    )


def _story_clauses(stories: Iterable[object]) -> Iterator[Clause]:
    for story in stories:
        for clause in _list(_object(story, "story").get("clauses"), "clauses"):
            yield _clause(clause)


def _texts(value: object, where: str) -> tuple[str, ...]:
    return tuple(_text(item, where) for item in _list(value, where))


def _story(value: object) -> Story:
    data = _object(value, "story")
    return Story(
        _text(data.get("id"), "story id"), _texts(data.get("requirements", []), "requirements")
    )


def _reconciled(value: object) -> tuple[str, ...]:
    """The stories a requirement maps to; an unmapped one must state why it is out of scope."""
    data = _object(value, "requirement_reconciliation entry")
    if "stories" in data:
        return _texts(data["stories"], "stories")
    _text(data.get("out_of_story_scope"), "out_of_story_scope")
    return ()


def _open_items(value: object) -> dict[str, str]:
    return {key: _text(item, key) for key, item in _object(value, "audited_open_items").items()}


def load_matrix(path: Path) -> Matrix:
    """Parse the registry; structural errors raise ``ValueError``."""
    raw = _object(json.loads(path.read_text(encoding="utf-8")), "matrix")
    stories = _list(raw.get("stories"), "stories")
    reconciliation = _object(raw.get("requirement_reconciliation", {}), "reconciliation")
    return Matrix(
        clauses=tuple(_story_clauses(stories)),
        stories=tuple(_story(story) for story in stories),
        reconciliation={key: _reconciled(entry) for key, entry in reconciliation.items()},
        audited_source_stories=_texts(raw.get("audited_source_stories", []), "audited"),
        audited_open_items=_open_items(raw.get("audited_open_items", {})),
    )


def _bad_clause_id(clause: Clause) -> str | None:
    if CLAUSE_PATTERN.match(clause.id):
        return None
    return f"{clause.id}: clause IDs look like STORY-NN.AC-N"


def _unknown_status(clause: Clause) -> str | None:
    if clause.status in STATUSES:
        return None
    return f"{clause.id}: unknown status {clause.status!r}"


def _unwitnessed(clause: Clause) -> str | None:
    if clause.status != "active" or clause.witnesses:
        return None
    return f"{clause.id}: an active clause needs at least one witness"


def _unowned(clause: Clause) -> str | None:
    if clause.status == "active" or (clause.owner and clause.target_date):
        return None
    return f"{clause.id}: a {clause.status} clause needs an owner and a target_date"


_CLAUSE_CHECKS: tuple[Callable[[Clause], str | None], ...] = (
    _bad_clause_id,
    _unknown_status,
    _unwitnessed,
    _unowned,
)


def _unknown_layer(clause_id: str, witness: Witness) -> str | None:
    if witness.layer in LAYERS:
        return None
    return f"{clause_id}: unknown witness layer {witness.layer!r}"


def _unknown_mode(clause_id: str, witness: Witness) -> str | None:
    if witness.config_mode in CONFIG_MODES:
        return None
    return f"{clause_id}: unknown witness config_mode {witness.config_mode!r}"


def _invalid_configs(clause_id: str, witness: Witness) -> str | None:
    configs = set(witness.required_configs)
    if configs and configs <= set(CONFIGS):
        return None
    return f"{clause_id}: {witness.test_id} has invalid required_configs"


_WITNESS_CHECKS: tuple[Callable[[str, Witness], str | None], ...] = (
    _unknown_layer,
    _unknown_mode,
    _invalid_configs,
)


def witness_pairs(matrix: Matrix) -> Iterator[tuple[Clause, Witness]]:
    """Every (clause, witness) binding of the registry."""
    for clause in matrix.clauses:
        for witness in clause.witnesses:
            yield clause, witness


def _clause_problems(clause: Clause) -> list[str]:
    found = [check(clause) for check in _CLAUSE_CHECKS]
    found += [check(clause.id, w) for w in clause.witnesses for check in _WITNESS_CHECKS]
    return [problem for problem in found if problem is not None]


def structural_problems(matrix: Matrix) -> list[str]:
    """Every registry-shape problem: IDs, statuses, owners, witness layers and configs."""
    problems: list[str] = []
    seen: set[str] = set()
    for clause in matrix.clauses:
        problems.extend(_clause_problems(clause))
        if clause.id in seen:
            problems.append(f"{clause.id}: duplicate clause ID")
        seen.add(clause.id)
    return problems


def blocked_report(matrix: Matrix) -> list[str]:
    """One visible ``BLOCKED`` line per clause that cannot count toward a green claim."""
    return [
        f"BLOCKED {clause.id} [{clause.status}] owner={clause.owner} target={clause.target_date}: "
        f"{clause.statement}"
        for clause in matrix.clauses
        if clause.status != "active"
    ]


def bare_test_id(classname: str, name: str, root: Path) -> str:
    """``tests.pkg.test_mod.TestCls`` + ``test_x[param]`` → ``tests/pkg/test_mod.py::TestCls::test_x``."""
    parts = classname.split(".")
    function = name.split("[", 1)[0]
    for cut in range(len(parts), 0, -1):
        module = Path(*parts[:cut]).with_suffix(".py")
        if (root / module).is_file():
            return "::".join([module.as_posix(), *parts[cut:], function])
    return "::".join([classname.replace(".", "/") + ".py", function])


def _outcome(case: ElementTree.Element) -> str:
    for kind in (*_FAILED_OUTCOMES, *_SKIPPED_OUTCOMES):
        if case.find(kind) is not None:
            return kind
    return "passed"


def _properties(case: ElementTree.Element) -> list[tuple[str, str]]:
    return [(item.get("name", ""), item.get("value", "")) for item in case.iter("property")]


def _executed(case: ElementTree.Element, root: Path) -> Executed:
    properties = _properties(case)
    clauses = tuple(value for name, value in properties if name == CLAUSE_PROPERTY)
    configs = [value for name, value in properties if name == CONFIG_PROPERTY]
    test_id = bare_test_id(case.get("classname", ""), case.get("name", ""), root)
    return Executed(test_id, _outcome(case), clauses, configs[0] if configs else None)


def parse_junit(path: Path, root: Path) -> list[Executed]:
    """Every test case of a pytest JUnit XML report."""
    tree = ElementTree.parse(path)
    return [_executed(case, root) for case in tree.iter("testcase")]


def _outcome_problems(executed: Sequence[Executed]) -> Iterator[str]:
    for case in executed:
        if case.outcome in _SKIPPED_OUTCOMES:
            yield f"{case.test_id}: skipped or xfail is never story evidence"
        if case.outcome in _FAILED_OUTCOMES:
            yield f"{case.test_id}: {case.outcome}"


def _is_story_test(test_id: str) -> bool:
    return test_id.startswith(f"{STORY_ROOT}/")


def _required_configs(matrix: Matrix, test_id: str) -> set[str]:
    witnesses = [witness for _, witness in witness_pairs(matrix) if witness.test_id == test_id]
    return {config for witness in witnesses for config in witness.required_configs}


def _binds(matrix: Matrix, clause_id: str, test_id: str) -> bool:
    clause = matrix.clause(clause_id)
    return clause is not None and any(w.test_id == test_id for w in clause.witnesses)


def _config_problem(matrix: Matrix, case: Executed, config: ConfigName) -> str | None:
    if case.config == config or config not in _required_configs(matrix, case.test_id):
        return None
    return f"{case.test_id}: ran in {case.config!r}, not the certified {config!r} configuration"


def _binding_problems(matrix: Matrix, case: Executed, config: ConfigName) -> Iterator[str]:
    if not case.clauses:
        yield f"{case.test_id}: orphan story test (no story clause marker)"
    mismatch = _config_problem(matrix, case, config)
    if mismatch is not None:
        yield mismatch
    yield from (
        f"{case.test_id}: claims {clause_id}, which the matrix does not bind to it"
        for clause_id in case.clauses
        if not _binds(matrix, clause_id, case.test_id)
    )


def _story_binding_problems(
    matrix: Matrix, executed: Sequence[Executed], config: ConfigName
) -> Iterator[str]:
    for case in executed:
        if _is_story_test(case.test_id):
            yield from _binding_problems(matrix, case, config)


def _passed_ids(executed: Sequence[Executed], config: ConfigName) -> set[str]:
    """Passed test IDs; a story test counts only when it ran in ``config``."""
    return {
        case.test_id
        for case in executed
        if case.outcome == "passed" and (case.config == config or not _is_story_test(case.test_id))
    }


def _clause_bound(executed: Sequence[Executed], witness: Witness, clause_id: str) -> bool:
    if not _is_story_test(witness.test_id):
        return True
    return any(case.test_id == witness.test_id and clause_id in case.clauses for case in executed)


def _witness_problem(
    executed: Sequence[Executed], passed: set[str], clause: Clause, witness: Witness
) -> str | None:
    if witness.test_id not in passed:
        return (
            f"{clause.id}: witness {witness.test_id} did not execute and pass"
            f" (expected: {witness.assertion_summary})"
        )
    if not _clause_bound(executed, witness, clause.id):
        return f"{clause.id}: {witness.test_id} ran without binding the clause"
    return None


def _witness_execution_problems(
    matrix: Matrix, executed: Sequence[Executed], config: ConfigName
) -> Iterator[str]:
    passed = _passed_ids(executed, config)
    required = [pair for pair in witness_pairs(matrix) if config in pair[1].required_configs]
    for clause, witness in required:
        problem = _witness_problem(executed, passed, clause, witness)
        if problem is not None:
            yield f"{problem} [{config}]"


def selected_test_ids(matrix: Matrix, config: ConfigName) -> list[str]:
    """Every pytest node the certification of ``config`` must execute."""
    external = {
        witness.test_id
        for _, witness in witness_pairs(matrix)
        if config in witness.required_configs and not _is_story_test(witness.test_id)
    }
    return [STORY_ROOT, *sorted(external)]


def _is_empty_test(function: ast.FunctionDef | ast.AsyncFunctionDef) -> bool:
    asserts = any(isinstance(node, ast.Assert) for node in ast.walk(function))
    raises = any(
        isinstance(node, ast.Attribute) and node.attr == "raises" for node in ast.walk(function)
    )
    return not (asserts or raises)


def module_test_functions(path: Path) -> Iterator[ast.FunctionDef | ast.AsyncFunctionDef]:
    """Every module-level ``test_*`` function of ``path``."""
    tree = ast.parse(path.read_text(encoding="utf-8"))
    for node in tree.body:
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef) and node.name.startswith(
            "test_"
        ):
            yield node


def empty_story_tests(root: Path) -> list[str]:
    """Story test functions that assert nothing (no ``assert`` and no ``pytest.raises``)."""
    return [
        f"{path.relative_to(root).as_posix()}::{function.name}: empty story test (no assertion)"
        for path in sorted((root / STORY_ROOT).glob("test_*.py"))
        for function in module_test_functions(path)
        if _is_empty_test(function)
    ]


def _count_problems(certification: Certification) -> Iterator[str]:
    if certification.collected == 0:
        yield "no story test was collected"
    if certification.executed != certification.collected:
        yield (
            f"collected {certification.collected} but executed {certification.executed}: "
            "every collected story test must run"
        )


def certify(
    matrix: Matrix, executed: Sequence[Executed], config: ConfigName, root: Path
) -> Certification:
    """Certify ``config`` from executed results; any problem fails the gate."""
    certification = Certification(blocked=blocked_report(matrix))
    certification.collected = len(executed)
    certification.executed = sum(1 for case in executed if case.outcome != "skipped")
    certification.problems.extend(structural_problems(matrix))
    certification.problems.extend(_outcome_problems(executed))
    certification.problems.extend(_story_binding_problems(matrix, executed, config))
    certification.problems.extend(_witness_execution_problems(matrix, executed, config))
    certification.problems.extend(empty_story_tests(root))
    certification.problems.extend(_count_problems(certification))
    certification.certified = sum(1 for clause in matrix.clauses if clause.status == "active")
    return certification


def render(certification: Certification, config: ConfigName) -> str:
    """The human report: counts, every BLOCKED clause, then every problem."""
    lines = [
        f"story gate [{config}]: collected {certification.collected}, executed "
        f"{certification.executed}, active clauses {certification.certified}, "
        f"blocked/gap clauses {len(certification.blocked)}",
        *certification.blocked,
        *(f"FAIL {problem}" for problem in certification.problems),
        f"story gate [{config}]: {'passed' if certification.passed else 'failed'}",
    ]
    return "\n".join(lines)
