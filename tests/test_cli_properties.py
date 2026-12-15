"""Property-based CLI contract tests using Hypothesis (#288, NFR-015)."""

from __future__ import annotations

import builtins
import contextlib
import io
import os
import tempfile
from collections.abc import Generator, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Literal, NoReturn

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

import polymarket_insider_tracker.__main__ as cli_main_module
from polymarket_insider_tracker.__main__ import EXIT_CONFIG_ERROR, EXIT_SUCCESS
from polymarket_insider_tracker.cli_flags import (
    PROG_NAME,
    LogLevelName,
    parse_cli_flags,
    render_help_text,
)

_DB_URL = "postgresql+psycopg://localhost/test"
_HELP_BYTES = render_help_text().encode("utf-8")
_VERSION_BYTES = f"{PROG_NAME} {cli_main_module.APP_VERSION}\n".encode()
_USAGE_LINE_2 = f"Run '{PROG_NAME} --help' for usage."
_ERROR_PREFIX = f"{PROG_NAME}: error: "

_CLASS_1_STDERR = (
    f"{_ERROR_PREFIX}unsupported flag --flagfile (configure via environment variables or .env)\n"
    f"{_USAGE_LINE_2}\n"
)
_CLASS_2_STDERR = f"{_ERROR_PREFIX}unsupported flag --undefok\n{_USAGE_LINE_2}\n"
_CLASS_6_STDERR = (
    f"{_ERROR_PREFIX}flag --health-port: value must be a base-10 integer between 1 and 65535\n"
    f"{_USAGE_LINE_2}\n"
)

_CANONICAL_LONG_NAMES: frozenset[str] = frozenset(
    {
        "help",
        "nohelp",
        "version",
        "noversion",
        "config-check",
        "noconfig-check",
        "dry-run",
        "nodry-run",
        "log-level",
        "health-port",
    }
)

_LOG_LEVELS: st.SearchStrategy[LogLevelName] = st.sampled_from(
    ("DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL")
)
_VALID_PORTS: st.SearchStrategy[int] = st.integers(min_value=1, max_value=65535)
_DRY_RUN_FLAGS: st.SearchStrategy[tuple[str, bool]] = st.sampled_from(
    (
        ("--dry-run", True),
        ("--dry-run=true", True),
        ("--dry-run=1", True),
        ("--nodry-run", False),
        ("--dry-run=false", False),
        ("--dry-run=0", False),
    )
)
_ENV_LOG_LEVEL_VALUES: st.SearchStrategy[str] = st.sampled_from(
    ("DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL", "debug", "invalid", "", "TRACE")
)
_ENV_DRY_RUN_VALUES: st.SearchStrategy[str] = st.sampled_from(
    ("true", "false", "1", "0", "maybe", "notabool", "", "2")
)
_ENV_PORT_VALUES: st.SearchStrategy[str] = st.sampled_from(
    ("8080", "9090", "1", "65535", "0", "-1", "70000", "abc", "", "0x1f90")
)

_VALID_INT_STRINGS: st.SearchStrategy[str] = st.one_of(
    st.integers(min_value=-200_000, max_value=200_000).map(str),
    st.from_regex(r"[ \t]*[+-]?0?[0-9]{1,5}(_[0-9]{1,3})?[ \t]*", fullmatch=True),
    st.sampled_from(("8080", "+8080", "-1", "8_080", " 8080 ", "08080", "0", "65536")),
)
_NON_INT_STRINGS: st.SearchStrategy[str] = st.one_of(
    st.sampled_from(
        (
            "",
            "abc",
            "0x1f90",
            "0o17620",
            "0b1010",
            "8080.0",
            "--config-check",
            "--version",
            "--flagfile=placeholder",
            "--undefok=foo",
            "-flagfile=placeholder",
            "-undefok=foo",
        )
    ),
    st.from_regex(r"0[xXoObB][0-9a-fA-F]{1,4}", fullmatch=True),
    st.from_regex(r"[a-zA-Z]{1,10}", fullmatch=True),
)
_OUT_OF_RANGE_PORT_TEXTS: st.SearchStrategy[str] = st.one_of(
    st.integers(min_value=-200_000, max_value=0).map(str),
    st.integers(min_value=65536, max_value=200_000).map(str),
    st.sampled_from(("-1", "0", "+0", "0000", "70_000", " 99999 ", "+65536")),
)

_NON_EAGER_CHUNK: st.SearchStrategy[tuple[str, ...]] = st.one_of(
    st.sampled_from(
        (
            ("--config-check",),
            ("--noconfig-check",),
            ("--config-check=true",),
            ("--config-check=false",),
            ("--dry-run",),
            ("--nodry-run",),
            ("--dry-run=true",),
            ("--dry-run=false",),
            ("--nohelp",),
            ("--help=false",),
            ("--help=0",),
            ("--noversion",),
            ("--version=false",),
            ("--version=f",),
        )
    ),
    _LOG_LEVELS.map(lambda level: (f"--log-level={level}",)),
    _LOG_LEVELS.map(lambda level: ("--log-level", level)),
    _VALID_PORTS.map(lambda port: (f"--health-port={port}",)),
    _VALID_PORTS.map(lambda port: ("--health-port", str(port))),
)

_UNKNOWN_FLAG_NAME: st.SearchStrategy[str] = st.from_regex(
    r"[a-z][a-z0-9_-]{0,12}", fullmatch=True
).filter(lambda name: name not in _CANONICAL_LONG_NAMES)

_DEFERRED_TOKEN: st.SearchStrategy[str] = st.sampled_from(
    (
        "__FLAGFILE_EQ__",
        "__SHORT_FLAGFILE_EQ__",
        "--flagfile",
        "--undefok=foo",
        "-undefok=foo",
        "--unknown",
        "--he",
        "--h",
        "--dry",
        "--conf",
        "-dry-run",
        "-h=true",
        "--noh",
        "extra",
        "-",
    )
)

_EAGER_TRIGGER: st.SearchStrategy[tuple[str, Literal["help", "version"]]] = st.sampled_from(
    (
        ("-h", "help"),
        ("--help", "help"),
        ("--help=true", "help"),
        ("--help=T", "help"),
        ("--help=1", "help"),
        ("--version", "version"),
        ("--version=true", "version"),
        ("--version=t", "version"),
        ("--version=1", "version"),
    )
)

_POST_EAGER_CHUNK: st.SearchStrategy[tuple[str, ...]] = st.one_of(
    _NON_EAGER_CHUNK,
    _DEFERRED_TOKEN.map(lambda tok: (tok,)),
    st.sampled_from(
        (
            ("--help",),
            ("--version",),
            ("--log-level", "INVALID"),
            ("--log-level", "--"),
            ("--health-port", "abc"),
            ("--health-port", "99999"),
            ("--nodry-run=true",),
            ("--",),
            ("--", "__FLAGFILE_EQ__"),
        )
    ),
)

_SECRET_PARTS: st.SearchStrategy[tuple[str, str]] = st.tuples(
    st.from_regex(r"USRSEC[A-Z0-9]{8,12}", fullmatch=True),
    st.from_regex(r"QRYSEC[A-Z0-9]{8,12}", fullmatch=True),
)


@dataclass(frozen=True)
class _MainProbeResult:
    exit_code: int | str | None
    stdout_bytes: bytes
    stderr_bytes: bytes
    open_count: int
    side_call_count: int


def _substitute_flagfile(tokens: Sequence[str], flagfile: Path) -> list[str]:
    replacements = {
        "__FLAGFILE_EQ__": f"--flagfile={flagfile}",
        "__SHORT_FLAGFILE_EQ__": f"-flagfile={flagfile}",
        "__FLAGFILE_PATH__": str(flagfile),
    }
    return [replacements.get(token, token) for token in tokens]


def _flatten_chunks(chunks: Sequence[tuple[str, ...]]) -> list[str]:
    return [token for chunk in chunks for token in chunk]


def _is_two_line_cli_error(stderr_text: str) -> bool:
    if "\r" in stderr_text or not stderr_text.endswith("\n"):
        return False
    lines = stderr_text[:-1].split("\n")
    return (
        len(lines) == 2
        and lines[0].startswith(_ERROR_PREFIX)
        and len(lines[0]) > len(_ERROR_PREFIX)
        and lines[1] == _USAGE_LINE_2
    )


def _probe_main_without_io(argv: Sequence[str]) -> _MainProbeResult:
    stdout_buf = io.StringIO()
    stderr_buf = io.StringIO()
    opens: list[object] = []
    side_calls: list[str] = []
    exit_code: int | str | None = None

    def spy_open(file: object, *args: object, **kwargs: object) -> NoReturn:
        _ = args, kwargs
        opens.append(file)
        raise AssertionError(f"unexpected file open: {file!r}")

    def spy_validate(*args: object, **kwargs: object) -> NoReturn:
        _ = args, kwargs
        side_calls.append("validate_config")
        raise AssertionError("validate_config must not be called")

    def spy_pipeline(*args: object, **kwargs: object) -> NoReturn:
        _ = args, kwargs
        side_calls.append("run_pipeline")
        raise AssertionError("run_pipeline must not be called")

    with (
        pytest.MonkeyPatch.context() as mp,
        contextlib.redirect_stdout(stdout_buf),
        contextlib.redirect_stderr(stderr_buf),
    ):
        mp.setattr(builtins, "open", spy_open)
        mp.setattr(cli_main_module, "validate_config", spy_validate)
        mp.setattr(cli_main_module, "run_pipeline", spy_pipeline)
        try:
            cli_main_module.main(argv)
        except SystemExit as exc:
            exit_code = exc.code

    return _MainProbeResult(
        exit_code=exit_code,
        stdout_bytes=stdout_buf.getvalue().encode("utf-8"),
        stderr_bytes=stderr_buf.getvalue().encode("utf-8"),
        open_count=len(opens),
        side_call_count=len(side_calls),
    )


def _invoke_main_real(argv: Sequence[str]) -> tuple[int | str | None, str, str]:
    stdout_buf = io.StringIO()
    stderr_buf = io.StringIO()
    exit_code: int | str | None = None
    with contextlib.redirect_stdout(stdout_buf), contextlib.redirect_stderr(stderr_buf):
        try:
            cli_main_module.main(argv)
        except SystemExit as exc:
            exit_code = exc.code
    return exit_code, stdout_buf.getvalue(), stderr_buf.getvalue()


def _apply_env_map(env_updates: Mapping[str, str | None]) -> None:
    for key, value in env_updates.items():
        if value is None:
            os.environ.pop(key, None)
        else:
            os.environ[key] = value


@contextlib.contextmanager
def _isolated_env_dir(
    env_updates: Mapping[str, str | None],
    dotenv_lines: Sequence[str] = (),
) -> Generator[Path, None, None]:
    saved_cwd = Path.cwd()
    watched = ("DATABASE_URL", "LOG_LEVEL", "DRY_RUN", "HEALTH_PORT", *env_updates.keys())
    saved_env = {key: os.environ.get(key) for key in watched}
    with tempfile.TemporaryDirectory() as tmpdir:
        work_dir = Path(tmpdir)
        if dotenv_lines:
            (work_dir / ".env").write_text("\n".join(dotenv_lines) + "\n", encoding="utf-8")
        os.chdir(work_dir)
        try:
            _apply_env_map({"LOG_LEVEL": None, "DRY_RUN": None, "HEALTH_PORT": None})
            _apply_env_map(env_updates)
            yield work_dir
        finally:
            os.chdir(saved_cwd)
            _apply_env_map(saved_env)


def _unsupported_construct_strategy() -> st.SearchStrategy[tuple[str, ...]]:
    return st.one_of(
        st.sampled_from(
            (
                ("__FLAGFILE_EQ__",),
                ("__SHORT_FLAGFILE_EQ__",),
                ("--flagfile", "__FLAGFILE_PATH__"),
                ("-flagfile", "__FLAGFILE_PATH__"),
                ("--undefok=foo",),
                ("-undefok=foo",),
                ("--undefok", "foo"),
                ("-undefok", "foo"),
                ("-dry-run",),
                ("-log-level",),
                ("-help",),
                ("-version",),
                ("-h=true",),
                ("-noh",),
                ("--noh",),
                ("--noh=true",),
                ("--h",),
                ("--h=1",),
                ("--dry",),
                ("--conf",),
                ("--ver",),
                ("--log",),
                ("--hea",),
                ("--hel",),
                ("--he",),
                ("--backtest",),
                ("--calibrate",),
                ("--config_check",),
                ("--no-dry-run",),
                ("extra",),
                ("-",),
                ("--dry-run", "false"),
                ("--config-check", "true"),
                ("--dry-run=maybe",),
                ("--config-check=yes",),
                ("--help=2",),
                ("--version=nope",),
                ("--nodry-run=true",),
                ("--noconfig-check=false",),
                ("--nohelp=1",),
                ("--noversion=0",),
                ("--log-level", "INVALID"),
                ("--log-level=debug",),
                ("--health-port", "0x1f90"),
                ("--health-port=8080.0",),
                ("--log-level",),
                ("--health-port",),
                ("--log-level", "--"),
                ("--health-port", "--"),
                ("--log-level", "--", "--help"),
                ("--log-level", "--", "INFO"),
                ("--",),
                ("--", "--help"),
                ("--", "--version"),
                ("--", "__FLAGFILE_EQ__"),
                ("--", "extra"),
            )
        ),
        _UNKNOWN_FLAG_NAME.map(lambda name: (f"--{name}",)),
        _UNKNOWN_FLAG_NAME.map(lambda name: (f"--{name}=val",)),
    )


def _secret_position_argv(url: str, position: str) -> list[str]:
    table: dict[str, list[str]] = {
        "flagfile": [f"--flagfile={url}"],
        "undefok": [f"--undefok={url}"],
        "unknown_name": [f"--{url}"],
        "unknown_value": [f"--unknown={url}"],
        "log_level_sep": ["--log-level", url],
        "log_level_eq": [f"--log-level={url}"],
        "health_port_sep": ["--health-port", url],
        "health_port_eq": [f"--health-port={url}"],
        "bool_eq": [f"--dry-run={url}"],
        "nobool_eq": [f"--nodry-run={url}"],
        "positional": [url],
        "separated_bool": ["--dry-run", url],
        "double_dash": ["--", url],
    }
    return table[position]


@given(
    cli_level=_LOG_LEVELS,
    dry_run_pair=_DRY_RUN_FLAGS,
    cli_port=_VALID_PORTS,
    env_level=_ENV_LOG_LEVEL_VALUES,
    env_dry_run=_ENV_DRY_RUN_VALUES,
    env_port=_ENV_PORT_VALUES,
    dotenv_level=_ENV_LOG_LEVEL_VALUES,
    dotenv_dry_run=_ENV_DRY_RUN_VALUES,
    dotenv_port=_ENV_PORT_VALUES,
)
@settings(max_examples=40, derandomize=True, deadline=None)
def test_cli_flags_override_arbitrary_valid_or_invalid_env_and_dotenv(
    cli_level: LogLevelName,
    dry_run_pair: tuple[str, bool],
    cli_port: int,
    env_level: str,
    env_dry_run: str,
    env_port: str,
    dotenv_level: str,
    dotenv_dry_run: str,
    dotenv_port: str,
) -> None:
    # Arrange
    dry_flag, expected_dry_run = dry_run_pair
    dotenv = (
        f"DATABASE_URL={_DB_URL}",
        f"LOG_LEVEL={dotenv_level}",
        f"DRY_RUN={dotenv_dry_run}",
        f"HEALTH_PORT={dotenv_port}",
    )
    env_updates: dict[str, str | None] = {
        "DATABASE_URL": None,
        "LOG_LEVEL": env_level,
        "DRY_RUN": env_dry_run,
        "HEALTH_PORT": env_port,
    }
    argv = [
        "--config-check",
        "--log-level",
        cli_level,
        dry_flag,
        "--health-port",
        str(cli_port),
    ]

    # Act
    with _isolated_env_dir(env_updates, dotenv):
        code, stdout_text, stderr_text = _invoke_main_real(argv)

    # Assert
    assert (
        code == EXIT_SUCCESS
        and stderr_text == ""
        and f"Log Level: {cli_level}" in stdout_text
        and f"Dry Run: {expected_dry_run}" in stdout_text
        and f"Health Port: {cli_port}" in stdout_text
    )


@given(text=_VALID_INT_STRINGS)
@settings(max_examples=120, derandomize=True, deadline=None)
def test_base10_int_parser_accepts_every_python_int_form_identically(text: str) -> None:
    # Arrange
    expected = int(text)

    # Act
    parsed_sep = parse_cli_flags(["--health-port", text]).health_port
    parsed_eq = parse_cli_flags([f"--health-port={text}"]).health_port

    # Assert
    assert (parsed_sep, parsed_eq) == (expected, expected)


@given(text=_NON_INT_STRINGS)
@settings(max_examples=80, derandomize=True, deadline=None)
def test_main_rejects_every_non_int_health_port_with_value_free_class_6(text: str) -> None:
    # Arrange
    with tempfile.TemporaryDirectory() as tmpdir:
        flagfile = Path(tmpdir) / "secret.flags"
        flagfile.write_text("--dry-run\n", encoding="utf-8")
        rendered = text.replace("placeholder", str(flagfile))

        # Act
        result = _probe_main_without_io(["--health-port", rendered])

    # Assert
    assert result == _MainProbeResult(
        exit_code=EXIT_CONFIG_ERROR,
        stdout_bytes=b"",
        stderr_bytes=_CLASS_6_STDERR.encode("utf-8"),
        open_count=0,
        side_call_count=0,
    )


@given(
    port_text=_OUT_OF_RANGE_PORT_TEXTS,
    extra_chunks=st.lists(
        st.sampled_from((("--config-check",), ("--dry-run",), ("--log-level", "INFO"))),
        max_size=2,
    ),
)
@settings(max_examples=40, derandomize=True, deadline=None)
def test_main_out_of_range_health_port_emits_preserved_diagnostic(
    port_text: str,
    extra_chunks: list[tuple[str, ...]],
) -> None:
    # Arrange
    port_int = int(port_text)
    expected_stderr = (
        "Configuration validation failed:\n"
        f"  health_port: Port must be between 1 and 65535, got {port_int}\n"
    )
    argv = [*_flatten_chunks(extra_chunks), "--health-port", port_text]

    # Act
    with _isolated_env_dir({"DATABASE_URL": _DB_URL}):
        outcome = _invoke_main_real(argv)

    # Assert
    assert outcome == (EXIT_CONFIG_ERROR, "", expected_stderr)


@given(
    prefix_chunks=st.lists(_NON_EAGER_CHUNK, max_size=3),
    bad_chunk=_unsupported_construct_strategy(),
    suffix_chunks=st.lists(_NON_EAGER_CHUNK, max_size=2),
)
@settings(max_examples=150, derandomize=True, deadline=None)
def test_non_eager_unsupported_construct_at_chunk_boundary_always_fails_closed(
    prefix_chunks: list[tuple[str, ...]],
    bad_chunk: tuple[str, ...],
    suffix_chunks: list[tuple[str, ...]],
) -> None:
    # Arrange
    with tempfile.TemporaryDirectory() as tmpdir:
        flagfile = Path(tmpdir) / "flags.txt"
        flagfile.write_text("--dry-run\n", encoding="utf-8")
        raw_argv = [*_flatten_chunks(prefix_chunks), *bad_chunk, *_flatten_chunks(suffix_chunks)]
        argv = _substitute_flagfile(raw_argv, flagfile)

        # Act
        result = _probe_main_without_io(argv)

    # Assert
    assert (
        result.exit_code == EXIT_CONFIG_ERROR
        and result.stdout_bytes == b""
        and _is_two_line_cli_error(result.stderr_bytes.decode("utf-8"))
        and result.open_count == 0
        and result.side_call_count == 0
    )


@given(
    prefix_chunks=st.lists(_NON_EAGER_CHUNK, max_size=2),
    directive=st.sampled_from(
        (
            ("__FLAGFILE_EQ__",),
            ("__SHORT_FLAGFILE_EQ__",),
            ("--flagfile", "__FLAGFILE_PATH__"),
            ("-flagfile", "__FLAGFILE_PATH__"),
        )
    ),
    trailing=st.sampled_from(((), ("--unknown",), ("--",), ("--", "--help"))),
)
@settings(max_examples=60, derandomize=True, deadline=None)
def test_standalone_flagfile_directive_always_exits_class_1_with_zero_file_opens(
    prefix_chunks: list[tuple[str, ...]],
    directive: tuple[str, ...],
    trailing: tuple[str, ...],
) -> None:
    # Arrange
    with tempfile.TemporaryDirectory() as tmpdir:
        flagfile = Path(tmpdir) / "injected.flags"
        flagfile.write_text("--dry-run\n", encoding="utf-8")
        argv = _substitute_flagfile(
            [*_flatten_chunks(prefix_chunks), *directive, *trailing],
            flagfile,
        )

        # Act
        result = _probe_main_without_io(argv)

    # Assert
    assert result == _MainProbeResult(
        exit_code=EXIT_CONFIG_ERROR,
        stdout_bytes=b"",
        stderr_bytes=_CLASS_1_STDERR.encode("utf-8"),
        open_count=0,
        side_call_count=0,
    )


@given(
    prefix_chunks=st.lists(_NON_EAGER_CHUNK, max_size=2),
    unknown_name=_UNKNOWN_FLAG_NAME,
    style=st.sampled_from(("--undefok=", "-undefok=")),
)
@settings(max_examples=60, derandomize=True, deadline=None)
def test_standalone_undefok_directive_never_suppresses_unknown_flags_and_exits_class_2(
    prefix_chunks: list[tuple[str, ...]],
    unknown_name: str,
    style: str,
) -> None:
    # Arrange
    argv = [*_flatten_chunks(prefix_chunks), f"{style}{unknown_name}", f"--{unknown_name}"]

    # Act
    result = _probe_main_without_io(argv)

    # Assert
    assert result == _MainProbeResult(
        exit_code=EXIT_CONFIG_ERROR,
        stdout_bytes=b"",
        stderr_bytes=_CLASS_2_STDERR.encode("utf-8"),
        open_count=0,
        side_call_count=0,
    )


@given(
    prefix_chunks=st.lists(
        st.one_of(_NON_EAGER_CHUNK, _DEFERRED_TOKEN.map(lambda tok: (tok,))),
        max_size=3,
    ),
    trigger_pair=_EAGER_TRIGGER,
    suffix_chunks=st.lists(_POST_EAGER_CHUNK, max_size=3),
)
@settings(max_examples=120, derandomize=True, deadline=None)
def test_eager_help_or_version_fires_exact_contract_bytes_with_zero_file_opens(
    prefix_chunks: list[tuple[str, ...]],
    trigger_pair: tuple[str, Literal["help", "version"]],
    suffix_chunks: list[tuple[str, ...]],
) -> None:
    # Arrange
    trigger_token, kind = trigger_pair
    expected_bytes = _HELP_BYTES if kind == "help" else _VERSION_BYTES
    with tempfile.TemporaryDirectory() as tmpdir:
        flagfile = Path(tmpdir) / "eager.flags"
        flagfile.write_text("--dry-run\n", encoding="utf-8")
        raw_argv = [
            *_flatten_chunks(prefix_chunks),
            trigger_token,
            *_flatten_chunks(suffix_chunks),
        ]
        argv = _substitute_flagfile(raw_argv, flagfile)

        # Act
        result = _probe_main_without_io(argv)

    # Assert
    assert result == _MainProbeResult(
        exit_code=EXIT_SUCCESS,
        stdout_bytes=expected_bytes,
        stderr_bytes=b"",
        open_count=0,
        side_call_count=0,
    )


@given(
    secrets=_SECRET_PARTS,
    position=st.sampled_from(
        (
            "flagfile",
            "undefok",
            "unknown_name",
            "unknown_value",
            "log_level_sep",
            "log_level_eq",
            "health_port_sep",
            "health_port_eq",
            "bool_eq",
            "nobool_eq",
            "positional",
            "separated_bool",
            "double_dash",
        )
    ),
)
@settings(max_examples=100, derandomize=True, deadline=None)
def test_credential_bearing_urls_never_echo_to_stdout_or_stderr(
    secrets: tuple[str, str],
    position: str,
) -> None:
    # Arrange
    user_secret, query_secret = secrets
    url = f"https://user:{user_secret}@host.example/path?token={query_secret}"
    argv = _secret_position_argv(url, position)

    # Act
    result = _probe_main_without_io(argv)
    stderr_text = result.stderr_bytes.decode("utf-8")

    # Assert
    assert (
        result.exit_code == EXIT_CONFIG_ERROR
        and result.stdout_bytes == b""
        and _is_two_line_cli_error(stderr_text)
        and user_secret not in stderr_text
        and query_secret not in stderr_text
    )
