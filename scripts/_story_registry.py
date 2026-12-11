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
    """One JUnit test case: its full node ID (parameters kept), bare test ID, outcome and
    recorded properties."""

    test_id: str
    outcome: str
    clauses: tuple[str, ...]
    config: str | None
    node_id: str = ""

    @property
    def node(self) -> str:
        return self.node_id or self.test_id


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


def strip_parameters(node_id: str) -> str:
    """``path.py::test_x[a-b]`` → ``path.py::test_x`` (the witness form of a node ID)."""
    return node_id.split("[", 1)[0]


def junit_node_id(classname: str, name: str, root: Path) -> str:
    """``tests.pkg.test_mod.TestCls`` + ``test_x[p]`` → ``tests/pkg/test_mod.py::TestCls::test_x[p]``.

    Parameter IDs are kept verbatim so every collected parameterized case stays distinct.
    """
    parts = classname.split(".")
    for cut in range(len(parts), 0, -1):
        module = Path(*parts[:cut]).with_suffix(".py")
        if (root / module).is_file():
            return "::".join([module.as_posix(), *parts[cut:], name])
    return "::".join([classname.replace(".", "/") + ".py", name])


_COLLECTED_LINE = re.compile(r"^(\S+\.py::\S.*)$")


def parse_collection(text: str) -> list[str]:
    """Every node ID printed by ``pytest --collect-only -q`` (summary lines ignored)."""
    return [
        match.group(1).rstrip()
        for match in map(_COLLECTED_LINE.match, text.splitlines())
        if match is not None
    ]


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
    node_id = junit_node_id(case.get("classname", ""), case.get("name", ""), root)
    config = configs[0] if configs else None
    return Executed(strip_parameters(node_id), _outcome(case), clauses, config, node_id)


def parse_junit(path: Path, root: Path) -> list[Executed]:
    """Every test case of a pytest JUnit XML report."""
    tree = ElementTree.parse(path)
    return [_executed(case, root) for case in tree.iter("testcase")]


def _outcome_problems(executed: Sequence[Executed]) -> Iterator[str]:
    for case in executed:
        if case.outcome in _SKIPPED_OUTCOMES:
            yield f"{case.node}: skipped or xfail is never story evidence"
        if case.outcome in _FAILED_OUTCOMES:
            yield f"{case.node}: {case.outcome}"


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


def _passed_nodes(executed: Sequence[Executed], config: ConfigName) -> set[str]:
    """Passed full node IDs; a story test counts only when it ran in ``config``."""
    return {
        case.node
        for case in executed
        if case.outcome == "passed" and (case.config == config or not _is_story_test(case.test_id))
    }


def _clause_bound(executed: Sequence[Executed], witness: Witness, clause_id: str) -> bool:
    if not _is_story_test(witness.test_id):
        return True
    return any(case.test_id == witness.test_id and clause_id in case.clauses for case in executed)


@dataclass(frozen=True)
class _Evidence:
    """What one configuration's run proved: the independent inventory and the passed nodes."""

    executed: Sequence[Executed]
    collected: Sequence[str]
    passed: set[str]

    def cases(self, test_id: str) -> list[str]:
        """Every collected (parameterized) case of the witness ``test_id``."""
        return [node for node in self.collected if strip_parameters(node) == test_id]


def _unpassed_cases(evidence: _Evidence, witness: Witness) -> list[str]:
    cases = evidence.cases(witness.test_id) or [witness.test_id]
    return [node for node in cases if node not in evidence.passed]


def _witness_problem(evidence: _Evidence, clause: Clause, witness: Witness) -> str | None:
    unpassed = _unpassed_cases(evidence, witness)
    if unpassed:
        return (
            f"{clause.id}: witness case(s) {', '.join(unpassed)} did not execute and pass"
            f" (expected: {witness.assertion_summary})"
        )
    if not _clause_bound(evidence.executed, witness, clause.id):
        return f"{clause.id}: {witness.test_id} ran without binding the clause"
    return None


def _witness_execution_problems(
    matrix: Matrix, evidence: _Evidence, config: ConfigName
) -> Iterator[str]:
    required = [pair for pair in witness_pairs(matrix) if config in pair[1].required_configs]
    for clause, witness in required:
        problem = _witness_problem(evidence, clause, witness)
        if problem is not None:
            yield f"{problem} [{config}]"


def _inventory_problems(evidence: _Evidence) -> Iterator[str]:
    """``executed == collected``: every independently collected node ran, nothing else did."""
    ran = {case.node for case in evidence.executed if case.outcome != "skipped"}
    yield from (
        f"{node}: collected but not executed (deselected or omitted)"
        for node in evidence.collected
        if node not in ran
    )
    yield from (
        f"{node}: executed but absent from the independent collection"
        for node in sorted(ran - set(evidence.collected))
    )


def selected_test_ids(matrix: Matrix, config: ConfigName) -> list[str]:
    """Every pytest node the certification of ``config`` must execute."""
    external = {
        witness.test_id
        for _, witness in witness_pairs(matrix)
        if config in witness.required_configs and not _is_story_test(witness.test_id)
    }
    return [STORY_ROOT, *sorted(external)]


_NESTED_SCOPES = (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)
_TERMINATORS = (ast.Return, ast.Raise, ast.Continue, ast.Break)
_STATEMENT_HOLDERS = (ast.stmt, ast.excepthandler, ast.match_case)
_BLOCK_FIELDS = ("body", "orelse", "finalbody")
TestFunction = ast.FunctionDef | ast.AsyncFunctionDef


def _reachable(block: Sequence[ast.stmt]) -> Iterator[ast.stmt]:
    """The statements of ``block`` up to and including its first unconditional exit."""
    for statement in block:
        yield statement
        if isinstance(statement, _TERMINATORS):
            return


_EMPTY_CONSTRUCTORS = frozenset(
    {"list", "tuple", "set", "frozenset", "dict", "str", "bytes", "bytearray"}
)
_EMPTY_LITERALS = (ast.List, ast.Tuple, ast.Set)


def _is_empty_constructor(node: ast.expr) -> bool:
    """A no-argument ``set()``/``list()``/``dict()``/... call, which builds an empty container."""
    if not isinstance(node, ast.Call) or node.args or node.keywords:
        return False
    return isinstance(node.func, ast.Name) and node.func.id in _EMPTY_CONSTRUCTORS


def _is_empty_literal(node: ast.expr) -> bool:
    """``[]``, ``()``, ``{}``, ``""`` or ``b""``: a literal that is statically empty."""
    if isinstance(node, _EMPTY_LITERALS):
        return not node.elts
    if isinstance(node, ast.Dict):
        return not node.keys
    return isinstance(node, ast.Constant) and isinstance(node.value, str | bytes) and not node.value


def _is_statically_empty(node: ast.expr) -> bool:
    """Whether iterating ``node`` provably yields nothing (``for x in []:`` never runs its body)."""
    return _is_empty_literal(node) or _is_empty_constructor(node) or _is_empty_range(node)


def _signed_int(node: ast.UnaryOp) -> int | None:
    value = _constant_int(node.operand)
    if value is None:
        return None
    if isinstance(node.op, ast.USub):
        return -value
    return value if isinstance(node.op, ast.UAdd) else None


def _constant_int(node: ast.expr) -> int | None:
    if isinstance(node, ast.UnaryOp):
        return _signed_int(node)
    if isinstance(node, ast.Constant) and isinstance(node.value, int):
        return node.value
    return None


def _range_is_empty(args: list[int]) -> bool:
    try:
        return len(range(*args)) == 0
    except ValueError:
        return True  # A zero step raises before reaching the loop body.
    except OverflowError:
        return False  # A range too large for len() is not empty.


def _is_range_call(node: ast.Call) -> bool:
    return (
        isinstance(node.func, ast.Name)
        and node.func.id == "range"
        and not node.keywords
        and 1 <= len(node.args) <= 3
    )


def _known_range_values(values: list[int | None]) -> bool:
    return _range_is_empty([value for value in values if value is not None])


def _is_empty_range(node: ast.expr) -> bool:
    if not isinstance(node, ast.Call) or not _is_range_call(node):
        return False
    values = [_constant_int(arg) for arg in node.args]
    if any(value is None for value in values):
        return False
    return _known_range_values(values)


def _negated_truth(node: ast.UnaryOp) -> bool | None:
    inner = _static_truth(node.operand)
    return None if inner is None else not inner


def _false_conjunction(node: ast.expr) -> bool:
    return (
        isinstance(node, ast.BoolOp)
        and isinstance(node.op, ast.And)
        and any(_static_truth(value) is False for value in node.values)
    )


def _static_truth(node: ast.expr) -> bool | None:
    """The truth value of ``node`` when it is statically known, else ``None``.

    A constant, a statically empty container (falsy), or ``not`` of either.
    """
    if _false_conjunction(node):
        return False
    if isinstance(node, ast.UnaryOp) and isinstance(node.op, ast.Not):
        return _negated_truth(node)
    if isinstance(node, ast.Constant):
        return bool(node.value)
    return False if _is_statically_empty(node) else None


def _live_branches(statement: ast.If | ast.While) -> list[list[ast.stmt]]:
    """Both branches, unless the test is static (``if False:`` runs only ``orelse``)."""
    truth = _static_truth(statement.test)
    if truth is None:
        return [statement.body, statement.orelse]
    return [statement.body] if truth else [statement.orelse]


def _loop_blocks(statement: ast.For | ast.AsyncFor) -> list[list[ast.stmt]]:
    """A loop over a statically empty iterable runs only its ``else`` block."""
    if _is_statically_empty(statement.iter):
        return [statement.orelse]
    return [statement.body, statement.orelse]


def _nested_blocks(statement: ast.stmt) -> list[list[ast.stmt]]:
    handlers: list[ast.ExceptHandler] = getattr(statement, "handlers", [])
    cases: list[ast.match_case] = getattr(statement, "cases", [])
    return [handler.body for handler in handlers] + [case.body for case in cases]


def _blocks(statement: ast.stmt) -> list[list[ast.stmt]]:
    """The statement blocks ``statement`` may execute."""
    if isinstance(statement, ast.If | ast.While):
        return _live_branches(statement)
    if isinstance(statement, ast.For | ast.AsyncFor):
        return _loop_blocks(statement)
    own: list[list[ast.stmt]] = [
        getattr(statement, name) for name in _BLOCK_FIELDS if hasattr(statement, name)
    ]
    return own + _nested_blocks(statement)


_COMPREHENSIONS = (ast.ListComp, ast.SetComp, ast.DictComp, ast.GeneratorExp)


def _short_circuit_operands(node: ast.BoolOp) -> Iterator[ast.expr]:
    """The operands evaluated before a static operand decides the result.

    ``False and x`` and ``True or x`` never evaluate ``x``.
    """
    stops_on = isinstance(node.op, ast.Or)
    for operand in node.values:
        yield operand
        if _static_truth(operand) is stops_on:
            return


def _conditional_operands(node: ast.IfExp) -> list[ast.expr]:
    """``a if False else b`` evaluates only ``b``; a dynamic test may evaluate either."""
    truth = _static_truth(node.test)
    if truth is None:
        return [node.test, node.body, node.orelse]
    return [node.test, node.body if truth else node.orelse]


def _clause_operands(generator: ast.comprehension) -> tuple[list[ast.AST], bool]:
    operands: list[ast.AST] = [generator.iter]
    if _is_statically_empty(generator.iter):
        return operands, False
    for condition in generator.ifs:
        operands.append(condition)
        if _static_truth(condition) is False:
            return operands, False
    return operands, True


def _comprehension_operands(node: ast.expr) -> list[ast.AST]:
    """Keep only expressions reachable before an empty iterable or false filter."""
    generators: list[ast.comprehension] = getattr(node, "generators", [])
    operands: list[ast.AST] = []
    for generator in generators:
        clause, live = _clause_operands(generator)
        operands.extend(clause)
        if not live:
            return operands
    if isinstance(node, ast.DictComp):
        return [*operands, node.key, node.value]
    if isinstance(node, ast.ListComp | ast.SetComp):
        return [*operands, node.elt]
    return operands


def _evaluated_children(node: ast.AST) -> list[ast.AST]:
    """The direct sub-expressions of ``node`` that can actually be evaluated."""
    if isinstance(node, ast.BoolOp):
        return list(_short_circuit_operands(node))
    if isinstance(node, ast.IfExp):
        return list(_conditional_operands(node))
    if isinstance(node, ast.GeneratorExp):
        return [node.generators[0].iter]
    if isinstance(node, _COMPREHENSIONS):
        return _comprehension_operands(node)
    return list(ast.iter_child_nodes(node))


def _live_nodes(node: ast.AST) -> Iterator[ast.AST]:
    """``node`` and the sub-expressions it can evaluate.

    Never enters an (uncalled) ``lambda`` body, an operand skipped by a static short circuit
    (``False and x``), the dead arm of a static conditional expression, or the body of a
    comprehension over a statically empty iterable.
    """
    if isinstance(node, ast.Lambda):
        return
    yield node
    for child in _evaluated_children(node):
        yield from _live_nodes(child)


def _expressions(statement: ast.stmt) -> Iterator[ast.AST]:
    """The expressions ``statement`` itself evaluates (not those of its nested blocks)."""
    for child in ast.iter_child_nodes(statement):
        if not isinstance(child, _STATEMENT_HOLDERS):
            yield from _live_nodes(child)


def _is_raises_target(target: ast.expr) -> bool:
    if isinstance(target, ast.Name):
        return target.id == "raises"
    if not isinstance(target, ast.Attribute) or target.attr != "raises":
        return False
    return isinstance(target.value, ast.Name) and target.value.id == "pytest"


def _is_raises_call(node: ast.AST) -> bool:
    """A callable-form ``pytest.raises`` invocation."""
    return isinstance(node, ast.Call) and _is_raises_target(node.func) and len(node.args) >= 2


def _entered_raises(statement: ast.stmt) -> bool:
    if not isinstance(statement, ast.With | ast.AsyncWith):
        return False
    return any(
        isinstance(item.context_expr, ast.Call) and _is_raises_target(item.context_expr.func)
        for item in statement.items
    )


def _statement_asserts(statement: ast.stmt) -> bool:
    if isinstance(statement, _NESTED_SCOPES):
        return False
    if isinstance(statement, ast.Assert):
        return True
    if _entered_raises(statement) or any(_is_raises_call(node) for node in _expressions(statement)):
        return True
    return any(_block_asserts(block) for block in _blocks(statement))


def _block_asserts(block: Sequence[ast.stmt]) -> bool:
    return any(_statement_asserts(statement) for statement in _reachable(block))


def is_empty_test(function: TestFunction) -> bool:
    """Whether no reachable statement of the executed test body asserts.

    Only an ``assert`` or an entered or callable-form ``pytest.raises`` counts.
    Nested ``def``/``async def``/``class`` bodies, uncalled ``lambda`` bodies, branches of a
    static test such as ``if False:``/``while False:``, loop bodies over a statically empty
    iterable such as ``for x in []:``, operands skipped by a static short circuit such as
    ``False and raises(...)``, and statements after an unconditional exit never run as part of
    the test, so their assertions do not count.
    """
    return not _block_asserts(function.body)


def _collected_node(node: ast.stmt, prefix: tuple[str, ...]) -> Iterator[tuple[str, TestFunction]]:
    if isinstance(node, TestFunction) and node.name.startswith("test"):
        yield "::".join((*prefix, node.name)), node
    if isinstance(node, ast.ClassDef) and node.name.startswith("Test"):
        yield from _collected_body(node.body, (*prefix, node.name))


def _collected_body(
    body: Sequence[ast.stmt], prefix: tuple[str, ...]
) -> Iterator[tuple[str, TestFunction]]:
    for node in body:
        yield from _collected_node(node, prefix)


def story_test_functions(path: Path) -> Iterator[tuple[str, TestFunction]]:
    """``(qualified name, function)`` for every top-level ``test*`` function and every
    ``test*`` method of a (nested) ``Test*`` class of ``path``, as pytest collects them."""
    tree = ast.parse(path.read_text(encoding="utf-8"))
    yield from _collected_body(tree.body, ())


def empty_story_tests(root: Path) -> list[str]:
    """Story tests whose reachable body asserts nothing (no ``assert``, no ``raises`` call)."""
    return [
        f"{path.relative_to(root).as_posix()}::{name}: empty story test (no assertion)"
        for path in sorted((root / STORY_ROOT).glob("test_*.py"))
        for name, function in story_test_functions(path)
        if is_empty_test(function)
    ]


def _missing_edges(
    sources: Mapping[str, tuple[str, ...]], targets: Mapping[str, tuple[str, ...]], arrow: str
) -> Iterator[str]:
    for source, linked in sources.items():
        yield from (
            f"{source} {arrow} {target}: not mirrored by {target}"
            for target in linked
            if source not in targets.get(target, ())
        )


def reconciliation_problems(matrix: Matrix, requirement_ids: set[str]) -> list[str]:
    """Every disagreement between story requirements and requirement reconciliation, both ways."""
    story_edges = {item.id: item.requirements for item in matrix.stories}
    problems = [
        f"requirement {r} is not reconciled"
        for r in sorted(requirement_ids - set(matrix.requirement_ids))
    ]
    problems += [
        f"reconciled requirement {r} is not in the requirements table"
        for r in sorted(set(matrix.requirement_ids) - requirement_ids)
    ]
    problems += _missing_edges(story_edges, matrix.reconciliation, "->")
    problems += _missing_edges(matrix.reconciliation, story_edges, "->")
    return problems


def _count_problems(certification: Certification) -> Iterator[str]:
    if certification.collected == 0:
        yield "no story test was collected"
    if certification.executed != certification.collected:
        yield (
            f"collected {certification.collected} but executed {certification.executed}: "
            "every collected story test must run"
        )


def certify(
    matrix: Matrix,
    executed: Sequence[Executed],
    config: ConfigName,
    root: Path,
    collected: Sequence[str],
) -> Certification:
    """Certify ``config`` from executed results against the independent ``collected`` inventory;
    any problem fails the gate."""
    evidence = _Evidence(executed, collected, _passed_nodes(executed, config))
    certification = Certification(blocked=blocked_report(matrix))
    certification.collected = len(collected)
    certification.executed = len({case.node for case in executed if case.outcome != "skipped"})
    certification.problems.extend(structural_problems(matrix))
    certification.problems.extend(_outcome_problems(executed))
    certification.problems.extend(_story_binding_problems(matrix, executed, config))
    certification.problems.extend(_witness_execution_problems(matrix, evidence, config))
    certification.problems.extend(_inventory_problems(evidence))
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
