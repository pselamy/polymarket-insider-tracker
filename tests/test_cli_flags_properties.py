"""Property-based tests for isolated absl-py CLI parsing invariants (#286)."""

from __future__ import annotations

import builtins
import contextlib
import copy
import tempfile
from collections.abc import Callable, Generator
from pathlib import Path
from typing import Literal, NoReturn, Protocol, cast

import pytest
from absl import flags as absl_flags
from hypothesis import given, settings
from hypothesis import strategies as st

from polymarket_insider_tracker.cli_flags import (
    CliUsageError,
    ParsedCliFlags,
    parse_cli_flags,
)

_TRUE_LITERALS: frozenset[str] = frozenset({"true", "t", "1"})
_FALSE_LITERALS: frozenset[str] = frozenset({"false", "f", "0"})
_VALID_LOG_LEVELS: frozenset[str] = frozenset({"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"})
_BOOL_FLAGS: frozenset[str] = frozenset({"help", "version", "config-check", "dry-run"})
_NEGATED_BOOL_FLAGS: frozenset[str] = frozenset(f"no{flag}" for flag in _BOOL_FLAGS)

_MSG_CLASS_3 = (
    "unknown flag (supported flags: -h, --help, --version, --config-check, "
    "--log-level, --dry-run, --nodry-run, --health-port)"
)
_MSG_CLASS_6 = "flag --health-port: value must be a base-10 integer between 1 and 65535"

_EagerOutcome = Literal["help", "version", "other"]

_ARGV_TOKENS: st.SearchStrategy[str] = st.sampled_from(
    [
        "-h",
        "--help",
        "--help=true",
        "--help=T",
        "--help=1",
        "--help=false",
        "--nohelp",
        "--help=bad",
        "--nohelp=1",
        "--version",
        "--version=true",
        "--version=t",
        "--version=1",
        "--version=false",
        "--noversion",
        "--version=bad",
        "--noversion=0",
        "--config-check",
        "--noconfig-check",
        "--config-check=bad",
        "--dry-run",
        "--nodry-run",
        "--dry-run=false",
        "--dry-run=bad",
        "--nodry-run=true",
        "--log-level",
        "DEBUG",
        "INFO",
        "INVALID",
        "--log-level=INFO",
        "--log-level=INVALID",
        "--health-port",
        "8080",
        "-1",
        "99999",
        "abc",
        "--health-port=8080",
        "--health-port=0x1f90",
        "--unknown",
        "--he",
        "--h",
        "--dry",
        "-dry-run",
        "--flagfile=real.flags",
        "-flagfile=real.flags",
        "--flagfile",
        "--undefok=foo",
        "-undefok=foo",
        "extra",
        "-",
        "--",
    ]
)

_PORT_TEXTS: st.SearchStrategy[str] = st.one_of(
    st.integers(min_value=-100_000, max_value=100_000).map(str),
    st.from_regex(r"[ \t]*[+-]?[0-9]{1,6}(_[0-9]{1,3})?[ \t]*", fullmatch=True),
    st.sampled_from(
        [
            "",
            "0x1f90",
            "0o17620",
            "0b1010",
            "8080.0",
            "abc",
            "--",
            "--flagfile=x",
            "--undefok=x",
            "--config-check",
            "+8080",
            "-1",
            "8_080",
            " 8080 ",
            "08080",
        ]
    ),
    st.text(max_size=12),
)

_SECRETS: st.SearchStrategy[str] = st.from_regex(r"SEC[A-Z0-9]{8,16}", fullmatch=True)

_STRICT_LONG_PREFIXES: tuple[str, ...] = tuple(
    flag[:length]
    for flag in (
        "--help",
        "--version",
        "--config-check",
        "--log-level",
        "--dry-run",
        "--nodry-run",
        "--health-port",
    )
    for length in range(3, len(flag))
)


def _is_valid_int_text(text: str) -> bool:
    try:
        int(text)
    except ValueError:
        return False
    return True


def _is_valid_bool_literal(text: str) -> bool:
    low = text.lower()
    return low in _TRUE_LITERALS or low in _FALSE_LITERALS


def _pre_double_dash(argv: list[str]) -> list[str]:
    if "--" in argv:
        return argv[: argv.index("--")]
    return list(argv)


def _oracle_value_token_ok(flag_token: str, value_token: str) -> bool:
    if flag_token == "--log-level":
        return value_token in _VALID_LOG_LEVELS
    return _is_valid_int_text(value_token)


def _oracle_inline_flag_outcome(name: str, value: str) -> Literal["help", "version", "ok", "err"]:
    if name in {"log-level", "health-port"}:
        return "ok" if _oracle_value_token_ok(f"--{name}", value) else "err"
    if name in _BOOL_FLAGS:
        return _oracle_inline_bool_outcome(name, value)
    if name in _NEGATED_BOOL_FLAGS:
        return "err"
    return "ok"


def _oracle_inline_bool_outcome(name: str, value: str) -> Literal["help", "version", "ok", "err"]:
    if not _is_valid_bool_literal(value):
        return "err"
    if value.lower() not in _TRUE_LITERALS:
        return "ok"
    if name == "help":
        return "help"
    if name == "version":
        return "version"
    return "ok"


def _oracle_single_token_outcome(token: str) -> Literal["help", "version", "ok", "err"]:
    if token in {"-h", "--help"}:
        return "help"
    if token == "--version":
        return "version"
    if token.startswith("--") and "=" in token:
        name, value = token[2:].split("=", 1)
        return _oracle_inline_flag_outcome(name, value)
    return "ok"


def _step_value_flag_oracle(tokens: list[str], index: int) -> tuple[_EagerOutcome | None, int]:
    if index + 1 >= len(tokens):
        return ("other", index + 1)
    if not _oracle_value_token_ok(tokens[index], tokens[index + 1]):
        return ("other", index + 2)
    return (None, index + 2)


def _step_eager_oracle(tokens: list[str], index: int) -> tuple[_EagerOutcome | None, int]:
    token = tokens[index]
    if token in {"--log-level", "--health-port"}:
        return _step_value_flag_oracle(tokens, index)
    step = _oracle_single_token_outcome(token)
    if step == "ok":
        return (None, index + 1)
    verdict: _EagerOutcome = "other" if step == "err" else step
    return (verdict, index + 1)


def _expected_eager_outcome(argv: list[str]) -> _EagerOutcome:
    tokens = _pre_double_dash(argv)
    index = 0
    while index < len(tokens):
        verdict, index = _step_eager_oracle(tokens, index)
        if verdict is not None:
            return verdict
    return "other"


def _actual_eager_outcome(argv: list[str]) -> _EagerOutcome:
    try:
        parsed = parse_cli_flags(argv)
    except CliUsageError:
        return "other"
    if parsed.help:
        return "help"
    if parsed.version:
        return "version"
    return "other"


def _parse_port_outcome(argv: list[str]) -> tuple[Literal["ok"], int] | tuple[Literal["err"], str]:
    try:
        parsed = parse_cli_flags(argv)
    except CliUsageError as exc:
        return ("err", str(exc))
    assert parsed.health_port is not None
    return ("ok", parsed.health_port)


def _reference_int_outcome(text: str) -> tuple[Literal["ok"], int] | tuple[Literal["err"], str]:
    try:
        return ("ok", int(text))
    except ValueError:
        return ("err", _MSG_CLASS_6)


def _record_opens_during_parse(argv: list[str]) -> list[object]:
    opened: list[object] = []

    def spy_open(file: object, *args: object, **kwargs: object) -> NoReturn:
        _ = args, kwargs
        opened.append(file)
        raise AssertionError(f"unexpected file open during CLI parsing: {file!r}")

    with pytest.MonkeyPatch.context() as mp, contextlib.suppress(CliUsageError):
        mp.setattr(builtins, "open", spy_open)
        parse_cli_flags(argv)
    return opened


@given(argv=st.lists(_ARGV_TOKENS, max_size=8))
@settings(max_examples=200, derandomize=True, deadline=None)
def test_eager_help_and_version_rule_matches_contract_oracle(argv: list[str]) -> None:
    # Arrange
    expected = _expected_eager_outcome(argv)

    # Act
    actual = _actual_eager_outcome(argv)

    # Assert
    assert actual == expected


@given(
    prefix=st.lists(_ARGV_TOKENS, max_size=4),
    suffix=st.lists(_ARGV_TOKENS, max_size=4),
    form=st.sampled_from(["--flagfile=", "-flagfile=", "--flagfile", "-flagfile"]),
)
@settings(max_examples=150, derandomize=True, deadline=None)
def test_zero_file_opens_for_any_argv_containing_a_flagfile_directive(
    prefix: list[str],
    suffix: list[str],
    form: str,
) -> None:
    # Arrange
    with tempfile.TemporaryDirectory() as temp_dir:
        flagfile = Path(temp_dir) / "injected.flags"
        flagfile.write_text("--dry-run\n", encoding="utf-8")
        injected = [f"{form}{flagfile}"] if form.endswith("=") else [form, str(flagfile)]
        argv = [*prefix, *injected, *suffix]

        # Act
        opened = _record_opens_during_parse(argv)

    # Assert
    assert opened == []


@given(text=_PORT_TEXTS)
@settings(max_examples=200, derandomize=True, deadline=None)
def test_inline_health_port_matches_python_int_parity(text: str) -> None:
    # Arrange
    expected = _reference_int_outcome(text)

    # Act
    actual = _parse_port_outcome([f"--health-port={text}"])

    # Assert
    assert actual == expected


@given(text=_PORT_TEXTS.filter(lambda candidate: candidate != "--"))
@settings(max_examples=200, derandomize=True, deadline=None)
def test_separated_health_port_matches_python_int_parity(text: str) -> None:
    # Arrange
    expected = _reference_int_outcome(text)

    # Act
    actual = _parse_port_outcome(["--health-port", text])

    # Assert
    assert actual == expected


@given(
    secret=_SECRETS,
    position=st.sampled_from(
        [
            "flagfile",
            "undefok",
            "unknown_name",
            "unknown_val",
            "log_level",
            "health_port",
            "bool_eq",
            "nobool_eq",
            "positional",
            "double_dash",
        ]
    ),
)
@settings(max_examples=120, derandomize=True, deadline=None)
def test_cli_usage_errors_never_echo_secret_in_any_position(secret: str, position: str) -> None:
    # Arrange
    argv_map: dict[str, list[str]] = {
        "flagfile": [f"--flagfile={secret}"],
        "undefok": [f"--undefok={secret}"],
        "unknown_name": [f"--{secret}"],
        "unknown_val": [f"--unknown={secret}"],
        "log_level": ["--log-level", secret],
        "health_port": ["--health-port", secret],
        "bool_eq": [f"--dry-run={secret}"],
        "nobool_eq": [f"--nodry-run={secret}"],
        "positional": [secret],
        "double_dash": ["--", secret],
    }

    # Act
    error_text = ""
    try:
        parse_cli_flags(argv_map[position])
    except CliUsageError as exc:
        error_text = str(exc)

    # Assert
    assert error_text != "" and secret not in error_text


@given(prefix=st.sampled_from(_STRICT_LONG_PREFIXES))
@settings(max_examples=60, derandomize=True, deadline=None)
def test_every_strict_long_flag_prefix_fails_as_unknown_flag(prefix: str) -> None:
    # Arrange
    argv = [prefix]

    # Act
    error_text = ""
    try:
        parse_cli_flags(argv)
    except CliUsageError as exc:
        error_text = str(exc)

    # Assert
    assert error_text == _MSG_CLASS_3


_GlobalFlagsSnapshot = tuple[tuple[tuple[str, object, int, bool], ...], bool]


class _ObservableFlag(Protocol):
    @property
    def value(self) -> object: ...

    present: int
    using_default_value: bool


def _snapshot_flag_entry(
    fv: absl_flags.FlagValues,
    name: str,
) -> tuple[str, object, int, bool]:
    flag = cast(_ObservableFlag, fv[name])
    return (name, copy.deepcopy(flag.value), flag.present, flag.using_default_value)


def _snapshot_global_absl_flags() -> _GlobalFlagsSnapshot:
    fv = absl_flags.FLAGS
    entries = tuple(_snapshot_flag_entry(fv, name) for name in sorted(fv))
    return (entries, fv.is_parsed())


def _register_global_sentinels(fv: absl_flags.FlagValues) -> list[str]:
    definers: tuple[tuple[str, Callable[[], object]], ...] = (
        ("dry-run", lambda: absl_flags.DEFINE_boolean("dry-run", False, "", flag_values=fv)),
        ("log-level", lambda: absl_flags.DEFINE_string("log-level", "INFO", "", flag_values=fv)),
        ("health-port", lambda: absl_flags.DEFINE_integer("health-port", 8080, "", flag_values=fv)),
    )
    added: list[str] = []
    for name, define in definers:
        if name not in fv:
            define()
            added.append(name)
    return added


@contextlib.contextmanager
def _with_global_sentinel_flags() -> Generator[None, None, None]:
    fv = absl_flags.FLAGS
    added = _register_global_sentinels(fv)
    try:
        yield
    finally:
        fv.remove_flag_values(added)


@given(argv=st.lists(_ARGV_TOKENS, max_size=6))
@settings(max_examples=100, derandomize=True, deadline=None)
def test_global_absl_flags_remains_unmodified_across_arbitrary_argvs(argv: list[str]) -> None:
    # Arrange
    with _with_global_sentinel_flags():
        before = _snapshot_global_absl_flags()

        # Act
        try:
            result: ParsedCliFlags | None = parse_cli_flags(argv)
        except CliUsageError:
            result = None
        _ = result
        after = _snapshot_global_absl_flags()

    # Assert
    assert after == before
