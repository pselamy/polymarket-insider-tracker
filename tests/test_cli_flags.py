"""Unit and contract tests for isolated absl-py CLI parsing (#286)."""

from __future__ import annotations

import builtins
import contextlib
import copy
import logging
import sys
from collections.abc import Callable, Generator, Sequence
from pathlib import Path
from typing import NoReturn, Protocol, cast

import pytest
from absl import flags as absl_flags

import polymarket_insider_tracker.__main__ as cli_main_module
from polymarket_insider_tracker.__main__ import (
    EXIT_CONFIG_ERROR,
    EXIT_SUCCESS,
    apply_cli_overrides,
    configure_logging,
    main,
    validate_config,
)
from polymarket_insider_tracker.cli_flags import (
    CliUsageError,
    LogLevelName,
    ParsedCliFlags,
    parse_cli_flags,
    registered_flag_names,
    render_help_text,
)
from polymarket_insider_tracker.config import Settings

REPO_ROOT = Path(__file__).resolve().parents[1]
CLI_CONTRACT_PATH = REPO_ROOT / "specs" / "005-readme-promised-cli" / "contracts" / "cli.md"
SECRET_URL = "https://user:CLI_SECRET_TOKEN@host/path?token=QUERY_SECRET"

MSG_CLASS_1 = "unsupported flag --flagfile (configure via environment variables or .env)"
MSG_CLASS_2 = "unsupported flag --undefok"
MSG_CLASS_3 = (
    "unknown flag (supported flags: -h, --help, --version, --config-check, "
    "--log-level, --dry-run, --nodry-run, --health-port)"
)
MSG_CLASS_4_LOG_LEVEL = "flag --log-level requires a value"
MSG_CLASS_4_HEALTH_PORT = "flag --health-port requires a value"
MSG_CLASS_5 = (
    "flag --log-level: value must be one of DEBUG, INFO, WARNING, ERROR, CRITICAL (case-sensitive)"
)
MSG_CLASS_6 = "flag --health-port: value must be a base-10 integer between 1 and 65535"
MSG_CLASS_9 = "unexpected positional argument (this command accepts options only)"
MSG_CLASS_10 = "unexpected '--' separator (this command accepts options only)"
MSG_CLASS_11 = "invalid command-line arguments"


def _expected_stderr(message: str) -> str:
    return (
        f"polymarket-insider-tracker: error: {message}\n"
        "Run 'polymarket-insider-tracker --help' for usage.\n"
    )


def _extract_contract_block(start_tag: str, end_tag: str) -> bytes:
    content = CLI_CONTRACT_PATH.read_text(encoding="utf-8")
    open_fence = f"<!-- {start_tag} -->\n```text\n"
    close_fence = f"\n```\n<!-- {end_tag} -->"
    start = content.index(open_fence) + len(open_fence)
    end = content.index(close_fence, start)
    return (content[start:end] + "\n").encode("utf-8")


def _run_main_capturing(
    argv: Sequence[str],
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> tuple[int | None, str, str, int]:
    opened: list[object] = []

    def spy_open(file: object, *args: object, **kwargs: object) -> NoReturn:
        _ = args, kwargs
        opened.append(file)
        raise AssertionError(f"unexpected file open during CLI parsing: {file!r}")

    monkeypatch.setattr(builtins, "open", spy_open)
    exit_code: int | None = None
    try:
        main(argv)
    except SystemExit as exc:
        exit_code = exc.code if isinstance(exc.code, int) else -1
    captured = capsys.readouterr()
    return exit_code, captured.out, captured.err, len(opened)


def _invoke_main_exit_code(argv: Sequence[str]) -> int | str | None:
    try:
        main(argv)
    except SystemExit as exc:
        return exc.code
    return None


def _require_valid_settings() -> Settings:
    settings = validate_config()
    if settings is None:
        raise RuntimeError("expected valid test settings")
    return settings


def _parse_error_message(argv: Sequence[str]) -> str | None:
    try:
        parse_cli_flags(argv)
    except CliUsageError as exc:
        return str(exc)
    return None


def _materialize_argv(template: tuple[str, ...], flagfile_path: Path) -> list[str]:
    return [token.replace("{F}", str(flagfile_path)) for token in template]


def _make_flagfile(tmp_path: Path) -> Path:
    flagfile = tmp_path / "real.flags"
    flagfile.write_text("--dry-run\n", encoding="utf-8")
    return flagfile


# ---------------------------------------------------------------------------
# Isolation, public API, and exact help/version bytes
# ---------------------------------------------------------------------------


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


def test_parse_cli_flags_leaves_global_absl_flags_untouched() -> None:
    # Arrange
    with _with_global_sentinel_flags():
        before = _snapshot_global_absl_flags()

        # Act
        parse_cli_flags(["--dry-run", "--log-level", "DEBUG", "--health-port", "8080"])
        after = _snapshot_global_absl_flags()

    # Assert
    assert after == before


def test_absl_app_and_logging_are_not_imported() -> None:
    # Arrange
    parse_cli_flags(["--config-check"])

    # Act
    forbidden_loaded = [name for name in ("absl.app", "absl.logging") if name in sys.modules]

    # Assert
    assert forbidden_loaded == []


def test_absl_handler_is_never_attached_to_root_logger() -> None:
    # Arrange
    parse_cli_flags(["--log-level", "INFO"])
    configure_logging("INFO")

    # Act
    handler_names = [type(handler).__name__ for handler in logging.getLogger().handlers]

    # Assert
    assert "ABSLHandler" not in handler_names


def test_main_module_removes_create_parser_and_argparse() -> None:
    # Arrange
    removed_names = ("create_parser", "argparse")

    # Act
    present = [name for name in removed_names if hasattr(cli_main_module, name)]

    # Assert
    assert present == []


def test_registered_flag_names_matches_contract_set() -> None:
    # Arrange
    expected = frozenset(
        {
            "-h",
            "--help",
            "--version",
            "--config-check",
            "--log-level",
            "--dry-run",
            "--nodry-run",
            "--health-port",
        }
    )

    # Act
    actual = registered_flag_names()

    # Assert
    assert actual == expected


def test_render_help_text_matches_contract_bytes_exactly() -> None:
    # Arrange
    expected = _extract_contract_block("cli-help:start", "cli-help:end")

    # Act
    actual = render_help_text().encode("utf-8")

    # Assert
    assert actual == expected


def test_render_help_text_has_exact_2404_byte_length() -> None:
    # Arrange
    expected_length = 2404

    # Act
    actual_length = len(render_help_text().encode("utf-8"))

    # Assert
    assert actual_length == expected_length


@pytest.mark.parametrize("flag", ["-h", "--help"])
def test_main_help_writes_exact_contract_bytes_and_exits_zero(
    flag: str,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Arrange
    expected_help = _extract_contract_block("cli-help:start", "cli-help:end").decode("utf-8")

    # Act
    outcome = _run_main_capturing([flag], capsys, monkeypatch)

    # Assert
    assert outcome == (EXIT_SUCCESS, expected_help, "", 0)


def test_main_version_writes_exact_33_contract_bytes_and_exits_zero(
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Arrange
    expected_version = _extract_contract_block("cli-version:start", "cli-version:end").decode(
        "utf-8"
    )

    # Act
    outcome = _run_main_capturing(["--version"], capsys, monkeypatch)

    # Assert
    assert outcome == (EXIT_SUCCESS, expected_version, "", 0)


# ---------------------------------------------------------------------------
# Valid flag forms, boolean syntax, base-10 int() forms, and last-wins
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("argv", "expected"),
    [
        ([], ParsedCliFlags()),
        (["--config-check"], ParsedCliFlags(config_check=True)),
        (["--noconfig-check"], ParsedCliFlags(config_check=False)),
        (["--config-check=true"], ParsedCliFlags(config_check=True)),
        (["--config-check=T"], ParsedCliFlags(config_check=True)),
        (["--config-check=1"], ParsedCliFlags(config_check=True)),
        (["--config-check=false"], ParsedCliFlags(config_check=False)),
        (["--config-check=F"], ParsedCliFlags(config_check=False)),
        (["--config-check=0"], ParsedCliFlags(config_check=False)),
        (["--config-check", "--noconfig-check"], ParsedCliFlags(config_check=False)),
        (["--dry-run"], ParsedCliFlags(dry_run=True)),
        (["--nodry-run"], ParsedCliFlags(dry_run=False)),
        (["--dry-run=true"], ParsedCliFlags(dry_run=True)),
        (["--dry-run=t"], ParsedCliFlags(dry_run=True)),
        (["--dry-run=1"], ParsedCliFlags(dry_run=True)),
        (["--dry-run=false"], ParsedCliFlags(dry_run=False)),
        (["--dry-run=f"], ParsedCliFlags(dry_run=False)),
        (["--dry-run=0"], ParsedCliFlags(dry_run=False)),
        (["--dry-run", "--nodry-run"], ParsedCliFlags(dry_run=False)),
        (["--nodry-run", "--dry-run"], ParsedCliFlags(dry_run=True)),
        (["--nohelp"], ParsedCliFlags(help=False)),
        (["--help=false"], ParsedCliFlags(help=False)),
        (["--noversion"], ParsedCliFlags(version=False)),
        (["--version=false"], ParsedCliFlags(version=False)),
        (["--help=true"], ParsedCliFlags(help=True)),
        (["--help=T"], ParsedCliFlags(help=True)),
        (["--help=1"], ParsedCliFlags(help=True)),
        (["--version=true"], ParsedCliFlags(version=True)),
        (["--version=T"], ParsedCliFlags(version=True)),
        (["--version=1"], ParsedCliFlags(version=True)),
        (["--help=false", "--version"], ParsedCliFlags(version=True)),
        (["--nohelp", "--version"], ParsedCliFlags(version=True)),
        (["--noversion", "--help"], ParsedCliFlags(help=True)),
        (["--log-level", "DEBUG"], ParsedCliFlags(log_level="DEBUG")),
        (["--log-level=INFO"], ParsedCliFlags(log_level="INFO")),
        (["--log-level", "WARNING"], ParsedCliFlags(log_level="WARNING")),
        (["--log-level=ERROR"], ParsedCliFlags(log_level="ERROR")),
        (["--log-level", "CRITICAL"], ParsedCliFlags(log_level="CRITICAL")),
        (["--log-level", "DEBUG", "--log-level", "ERROR"], ParsedCliFlags(log_level="ERROR")),
        (["--health-port", "8080"], ParsedCliFlags(health_port=8080)),
        (["--health-port=8080"], ParsedCliFlags(health_port=8080)),
        (["--health-port", "+8080"], ParsedCliFlags(health_port=8080)),
        (["--health-port", "-1"], ParsedCliFlags(health_port=-1)),
        (["--health-port=-1"], ParsedCliFlags(health_port=-1)),
        (["--health-port", "8_080"], ParsedCliFlags(health_port=8080)),
        (["--health-port", " 8080 "], ParsedCliFlags(health_port=8080)),
        (["--health-port", "08080"], ParsedCliFlags(health_port=8080)),
        (["--health-port", "0"], ParsedCliFlags(health_port=0)),
        (["--health-port", "70000"], ParsedCliFlags(health_port=70000)),
        (["--health-port", "8080", "--health-port", "9090"], ParsedCliFlags(health_port=9090)),
    ],
)
def test_parse_cli_flags_accepts_valid_invocations(
    argv: list[str], expected: ParsedCliFlags
) -> None:
    # Arrange
    # Act
    actual = parse_cli_flags(argv)

    # Assert
    assert actual == expected


# ---------------------------------------------------------------------------
# apply_cli_overrides and preserved #5 out-of-range --health-port message
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("env_dry_run", "parsed_dry_run", "expected"),
    [
        ("false", None, False),
        ("true", None, True),
        ("false", True, True),
        ("true", False, False),
    ],
)
def test_apply_cli_overrides_handles_tri_state_dry_run(
    monkeypatch: pytest.MonkeyPatch,
    env_dry_run: str,
    parsed_dry_run: bool | None,
    expected: bool,
) -> None:
    # Arrange
    monkeypatch.setenv("DATABASE_URL", "postgresql+psycopg://localhost/test")
    monkeypatch.setenv("DRY_RUN", env_dry_run)
    settings = _require_valid_settings()

    # Act
    apply_cli_overrides(settings, ParsedCliFlags(dry_run=parsed_dry_run))

    # Assert
    assert settings.dry_run is expected


@pytest.mark.parametrize(
    ("parsed_level", "expected"),
    [(None, "WARNING"), ("DEBUG", "DEBUG")],
)
def test_apply_cli_overrides_handles_optional_log_level(
    monkeypatch: pytest.MonkeyPatch,
    parsed_level: LogLevelName | None,
    expected: str,
) -> None:
    # Arrange
    monkeypatch.setenv("DATABASE_URL", "postgresql+psycopg://localhost/test")
    monkeypatch.setenv("LOG_LEVEL", "WARNING")
    settings = _require_valid_settings()

    # Act
    apply_cli_overrides(settings, ParsedCliFlags(log_level=parsed_level))

    # Assert
    assert settings.log_level == expected


@pytest.mark.parametrize(
    ("parsed_port", "expected"),
    [(None, 8080), (9091, 9091)],
)
def test_apply_cli_overrides_handles_optional_health_port(
    monkeypatch: pytest.MonkeyPatch,
    parsed_port: int | None,
    expected: int,
) -> None:
    # Arrange
    monkeypatch.setenv("DATABASE_URL", "postgresql+psycopg://localhost/test")
    monkeypatch.setenv("HEALTH_PORT", "8080")
    settings = _require_valid_settings()

    # Act
    apply_cli_overrides(settings, ParsedCliFlags(health_port=parsed_port))

    # Assert
    assert settings.health_port == expected


def test_main_nodry_run_config_check_exits_zero(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Arrange
    monkeypatch.setenv("DATABASE_URL", "postgresql+psycopg://localhost/test")
    monkeypatch.setenv("DRY_RUN", "true")

    # Act
    exit_code = _invoke_main_exit_code(["--config-check", "--nodry-run"])

    # Assert
    assert exit_code == EXIT_SUCCESS


def test_main_nodry_run_overrides_valid_dry_run_env_in_config_check(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    # Arrange
    monkeypatch.setenv("DATABASE_URL", "postgresql+psycopg://localhost/test")
    monkeypatch.setenv("DRY_RUN", "true")

    # Act
    with contextlib.suppress(SystemExit):
        main(["--config-check", "--nodry-run"])
    stdout = capsys.readouterr().out

    # Assert
    assert "Dry Run: False" in stdout


@pytest.mark.parametrize("bad_port", ["-1", "0", "70000", "99999"])
def test_main_out_of_range_health_port_preserves_exact_config_message(
    bad_port: str,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    # Arrange
    monkeypatch.setenv("DATABASE_URL", "postgresql+psycopg://localhost/test")
    expected = (
        EXIT_CONFIG_ERROR,
        "",
        "Configuration validation failed:\n"
        f"  health_port: Port must be between 1 and 65535, got {bad_port}\n",
        0,
    )

    # Act
    actual = _run_main_capturing(["--health-port", bad_port], capsys, monkeypatch)

    # Assert
    assert actual == expected


# ---------------------------------------------------------------------------
# Contract §2.3 invocation table (every row) + additional verified cases
# ---------------------------------------------------------------------------


_EAGER_HELP_TEMPLATES: tuple[tuple[str, ...], ...] = (
    # §2.3 table row 1
    ("--help", "--flagfile={F}"),
    ("--flagfile={F}", "--help"),
    ("-h", "--flagfile={F}"),
    ("--flagfile={F}", "-h"),
    # §2.3 table row 2
    ("--help", "--flagfile", "{F}"),
    ("--flagfile", "{F}", "--help"),
    ("--flagfile", "--help"),
    ("--help", "-flagfile={F}"),
    ("-flagfile={F}", "--help"),
    # §2.3 table row 4
    ("--help", "--undefok=foo"),
    ("--undefok=foo", "--help"),
    ("--undefok", "--help"),
    ("-h", "--undefok=foo"),
    # §2.3 table row 7
    ("--flagfile={F}", "--help", "--version"),
    # §2.3 table row 8
    ("--help", "--", "--flagfile={F}"),
    ("--help", "--log-level", "--flagfile={F}"),
    # §2.3 additional verified eager-help combinations
    ("--help", "--version"),
    ("--help", "--unknown"),
    ("--unknown", "--help"),
    ("--he", "--help"),
    ("--help", "--he"),
    ("--h", "--help"),
    ("--help", "--h"),
    ("--dry", "--help"),
    ("--help", "--dry"),
    ("-dry-run", "--help"),
    ("--help", "-dry-run"),
    ("--help", "extra"),
    ("extra", "--help"),
    ("--help", "false"),
    ("-h", "false"),
    ("--dry-run", "false", "--help"),
    ("--help", "--log-level", "INVALID"),
    ("--help", "--log-level", "--"),
    ("--help", "--nodry-run=true"),
    ("--help", "--"),
    ("--unknown", "--help", "--"),
    ("--health-port", "99999", "--help"),
    ("--health-port", "-1", "--help"),
)


@pytest.mark.parametrize("template", _EAGER_HELP_TEMPLATES)
def test_contract_section_2_3_eager_help_cases_exit_zero_with_zero_file_opens(
    template: tuple[str, ...],
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Arrange
    argv = _materialize_argv(template, _make_flagfile(tmp_path))
    expected = (EXIT_SUCCESS, render_help_text(), "", 0)

    # Act
    actual = _run_main_capturing(argv, capsys, monkeypatch)

    # Assert
    assert actual == expected


_EAGER_VERSION_TEMPLATES: tuple[tuple[str, ...], ...] = (
    # §2.3 table row 3
    ("--version", "--flagfile={F}"),
    ("--flagfile={F}", "--version"),
    ("--version", "--flagfile", "{F}"),
    ("--flagfile", "{F}", "--version"),
    ("--flagfile", "--version"),
    # §2.3 table row 5
    ("--version", "--undefok=foo"),
    ("--undefok=foo", "--version"),
    ("--undefok", "--version"),
    # §2.3 table row 6
    ("--flagfile={F}", "--version", "--help"),
    # §2.3 table row 9
    ("--version", "--", "--flagfile={F}"),
    ("--version", "--health-port", "--flagfile={F}"),
    # §2.3 additional verified eager-version combinations
    ("--version", "--help"),
    ("--version", "--unknown"),
    ("--unknown", "--version"),
    ("--he", "--version"),
    ("--version", "--he"),
    ("--version", "extra"),
    ("extra", "--version"),
    ("--version", "false"),
    ("--version", "--"),
)


@pytest.mark.parametrize("template", _EAGER_VERSION_TEMPLATES)
def test_contract_section_2_3_eager_version_cases_exit_zero_with_zero_file_opens(
    template: tuple[str, ...],
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Arrange
    argv = _materialize_argv(template, _make_flagfile(tmp_path))
    expected = (EXIT_SUCCESS, "polymarket-insider-tracker 0.1.0\n", "", 0)

    # Act
    actual = _run_main_capturing(argv, capsys, monkeypatch)

    # Assert
    assert actual == expected


_ERROR_INVOCATION_CASES: tuple[tuple[tuple[str, ...], str], ...] = (
    # §2.3 table row 10 (Class 1)
    (("--flagfile={F}",), MSG_CLASS_1),
    (("-flagfile={F}",), MSG_CLASS_1),
    (("--flagfile", "{F}"), MSG_CLASS_1),
    (("--help=false", "--flagfile={F}"), MSG_CLASS_1),
    (("--nohelp", "--flagfile={F}"), MSG_CLASS_1),
    (("--flagfile",), MSG_CLASS_1),
    (("-flagfile",), MSG_CLASS_1),
    (("--flagfile={F}", "--undefok=foo"), MSG_CLASS_1),
    # §2.3 table row 11 (Class 2)
    (("--undefok=foo",), MSG_CLASS_2),
    (("-undefok=foo",), MSG_CLASS_2),
    (("--undefok", "foo"), MSG_CLASS_2),
    (("--version=false", "--undefok=foo"), MSG_CLASS_2),
    (("--undefok=unknown", "--unknown"), MSG_CLASS_2),
    (("--undefok",), MSG_CLASS_2),
    (("-undefok",), MSG_CLASS_2),
    (("--undefok=foo", "--flagfile={F}"), MSG_CLASS_2),
    # §2.3 table row 12 (Class 1 before Stage 3)
    (("--flagfile={F}", "--", "--help"), MSG_CLASS_1),
    (("--flagfile={F}", "--"), MSG_CLASS_1),
    (("--undefok=foo", "--"), MSG_CLASS_2),
    # §2.3 table row 13 (Class 10)
    (("--", "--flagfile={F}"), MSG_CLASS_10),
    (("--", "--flagfile={F}", "--help"), MSG_CLASS_10),
    # §2.3 table row 14 (Class 5)
    (("--flagfile={F}", "--log-level", "INVALID", "--help"), MSG_CLASS_5),
    (("--log-level", "INVALID", "--flagfile={F}", "--help"), MSG_CLASS_5),
    (("--log-level", "--flagfile={F}", "--help"), MSG_CLASS_5),
    (("--log-level=--flagfile={F}", "--help"), MSG_CLASS_5),
    # §2.3 table row 15 (Class 6)
    (("--health-port", "--flagfile={F}", "--help"), MSG_CLASS_6),
    (("--health-port=--flagfile={F}", "--help"), MSG_CLASS_6),
    # §2.3 table row 16 (Class 1 over Class 3)
    (("--unknown", "--flagfile={F}"), MSG_CLASS_1),
    (("--flagfile={F}", "--unknown"), MSG_CLASS_1),
    (("--he", "--flagfile={F}"), MSG_CLASS_1),
    # §2.3 & §5.1 Class 3 (unknown, abbreviations, underscore, single-dash, absl built-ins)
    (("--unknown",), MSG_CLASS_3),
    (("--unknown", "--"), MSG_CLASS_3),
    (("--unknown", "--", "--help"), MSG_CLASS_3),
    (("--he", "--"), MSG_CLASS_3),
    (("-dry-run", "--"), MSG_CLASS_3),
    (("--dry",), MSG_CLASS_3),
    (("--conf",), MSG_CLASS_3),
    (("--ver",), MSG_CLASS_3),
    (("--log",), MSG_CLASS_3),
    (("--hea",), MSG_CLASS_3),
    (("--hel",), MSG_CLASS_3),
    (("--he",), MSG_CLASS_3),
    (("--h",), MSG_CLASS_3),
    (("--h=true",), MSG_CLASS_3),
    (("--backtest",), MSG_CLASS_3),
    (("--calibrate",), MSG_CLASS_3),
    (("--config_check",), MSG_CLASS_3),
    (("--log_level", "INFO"), MSG_CLASS_3),
    (("--dry_run",), MSG_CLASS_3),
    (("--health_port", "8080"), MSG_CLASS_3),
    (("--no-dry-run",), MSG_CLASS_3),
    (("-dry-run",), MSG_CLASS_3),
    (("-log-level", "INFO"), MSG_CLASS_3),
    (("-help",), MSG_CLASS_3),
    (("-version",), MSG_CLASS_3),
    (("-config-check",), MSG_CLASS_3),
    (("-health-port", "8080"), MSG_CLASS_3),
    (("-nodry-run",), MSG_CLASS_3),
    (("-h=true",), MSG_CLASS_3),
    (("-h=false",), MSG_CLASS_3),
    (("-h=invalid",), MSG_CLASS_3),
    (("-noh",), MSG_CLASS_3),
    (("--noh",), MSG_CLASS_3),
    (("--noh=true",), MSG_CLASS_3),
    (("-hh",), MSG_CLASS_3),
    (("---dry-run",), MSG_CLASS_3),
    (("--help=false", "--unknown"), MSG_CLASS_3),
    (("--nohelp", "--unknown"), MSG_CLASS_3),
    (("--help=false", "--he"), MSG_CLASS_3),
    (("--nohelp", "--he"), MSG_CLASS_3),
    (("--__banned_flagfile_sentinel__",), MSG_CLASS_3),
    (("--__banned_undefok_sentinel__",), MSG_CLASS_3),
    # §8.1 excluded absl.app / absl.logging flags (all 19 long + 2 short)
    (("--helpshort",), MSG_CLASS_3),
    (("--helpfull",), MSG_CLASS_3),
    (("--helpxml",), MSG_CLASS_3),
    (("-?",), MSG_CLASS_3),
    (("--only_check_args",), MSG_CLASS_3),
    (("--only_check_flags",), MSG_CLASS_3),
    (("--pdb",), MSG_CLASS_3),
    (("--pdb_post_mortem",), MSG_CLASS_3),
    (("--run_with_pdb",), MSG_CLASS_3),
    (("--run_with_profiling",), MSG_CLASS_3),
    (("--profile_file=out.prof",), MSG_CLASS_3),
    (("--use_cprofile_for_profiling",), MSG_CLASS_3),
    (("--verbosity=1",), MSG_CLASS_3),
    (("-v=1",), MSG_CLASS_3),
    (("--logtostderr",), MSG_CLASS_3),
    (("--alsologtostderr",), MSG_CLASS_3),
    (("--log_dir=/tmp",), MSG_CLASS_3),
    (("--stderrthreshold=INFO",), MSG_CLASS_3),
    (("--showprefixforinfo",), MSG_CLASS_3),
    (("--logger_levels=foo:INFO",), MSG_CLASS_3),
    # §5.1 Class 4 (missing value at end or immediately before --)
    (("--log-level",), MSG_CLASS_4_LOG_LEVEL),
    (("--health-port",), MSG_CLASS_4_HEALTH_PORT),
    (("--log-level", "--"), MSG_CLASS_4_LOG_LEVEL),
    (("--health-port", "--"), MSG_CLASS_4_HEALTH_PORT),
    (("--log-level", "--", "--help"), MSG_CLASS_4_LOG_LEVEL),
    (("--log-level", "--", "INFO"), MSG_CLASS_4_LOG_LEVEL),
    # §5.1 Class 5 (invalid --log-level)
    (("--log-level", "INVALID"), MSG_CLASS_5),
    (("--log-level=debug",), MSG_CLASS_5),
    (("--log-level=",), MSG_CLASS_5),
    (("--log-level=--",), MSG_CLASS_5),
    (("--log-level", "--dry-run"), MSG_CLASS_5),
    (("--log-level", "-h"), MSG_CLASS_5),
    (("--log-level", "--help"), MSG_CLASS_5),
    (("--log-level", "INVALID", "--help"), MSG_CLASS_5),
    (("--he", "--log-level", "INVALID"), MSG_CLASS_5),
    (("--log-level", "INVALID", "--he"), MSG_CLASS_5),
    # §5.1 Class 6 (invalid --health-port)
    (("--health-port", "abc"), MSG_CLASS_6),
    (("--health-port", "0x1f90"), MSG_CLASS_6),
    (("--health-port", "0o17620"), MSG_CLASS_6),
    (("--health-port", "0b1010"), MSG_CLASS_6),
    (("--health-port", ""), MSG_CLASS_6),
    (("--health-port=",), MSG_CLASS_6),
    (("--health-port", "8080.0"), MSG_CLASS_6),
    (("--health-port", "--config-check"), MSG_CLASS_6),
    (("--health-port", "--version"), MSG_CLASS_6),
    (("--health-port=--",), MSG_CLASS_6),
    # §5.1 Class 7 (invalid boolean assignment)
    (("--dry-run=maybe",), "flag --dry-run: value must be a boolean (true, false, t, f, 1, 0)"),
    (("--dry-run=",), "flag --dry-run: value must be a boolean (true, false, t, f, 1, 0)"),
    (
        ("--config-check=yes",),
        "flag --config-check: value must be a boolean (true, false, t, f, 1, 0)",
    ),
    (("--help=2",), "flag --help: value must be a boolean (true, false, t, f, 1, 0)"),
    (("--version=SECRET",), "flag --version: value must be a boolean (true, false, t, f, 1, 0)"),
    # §5.1 Class 8 (negated boolean given = value)
    (("--nodry-run=true",), "flag --nodry-run does not take a value"),
    (("--nodry-run=true", "--help"), "flag --nodry-run does not take a value"),
    (("--nodry-run=",), "flag --nodry-run does not take a value"),
    (("--noconfig-check=false",), "flag --noconfig-check does not take a value"),
    (("--nohelp=1",), "flag --nohelp does not take a value"),
    (("--noversion=0",), "flag --noversion does not take a value"),
    # §5.1 Class 9 (unexpected positional argument)
    (("extra",), MSG_CLASS_9),
    (("--dry-run", "false"), MSG_CLASS_9),
    (("--dry-run", "true"), MSG_CLASS_9),
    (("--config-check", "false"), MSG_CLASS_9),
    (("-",), MSG_CLASS_9),
    (("--=foo",), MSG_CLASS_9),
    # §5.1 Class 10 (bare -- and -- <tokens>)
    (("--",), MSG_CLASS_10),
    (("--config-check", "--"), MSG_CLASS_10),
    (("--", "--help"), MSG_CLASS_10),
    (("--", "--version"), MSG_CLASS_10),
    (("--", "extra"), MSG_CLASS_10),
    (("--config-check", "--", "extra"), MSG_CLASS_10),
    (("extra", "--"), MSG_CLASS_10),
    (("--dry-run", "false", "--"), MSG_CLASS_10),
)


@pytest.mark.parametrize(("template", "expected_msg"), _ERROR_INVOCATION_CASES)
def test_contract_error_cases_exit_two_with_exact_value_free_stderr_and_zero_file_opens(
    template: tuple[str, ...],
    expected_msg: str,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Arrange
    argv = _materialize_argv(template, _make_flagfile(tmp_path))
    expected = (EXIT_CONFIG_ERROR, "", _expected_stderr(expected_msg), 0)

    # Act
    actual = _run_main_capturing(argv, capsys, monkeypatch)

    # Assert
    assert actual == expected


# ---------------------------------------------------------------------------
# Secret non-echo across every §5.1 position (Classes 1-10)
# ---------------------------------------------------------------------------


_SECRET_POSITION_CASES: tuple[tuple[list[str], str], ...] = (
    ([f"--flagfile={SECRET_URL}"], MSG_CLASS_1),
    ([f"--undefok={SECRET_URL}"], MSG_CLASS_2),
    ([f"--{SECRET_URL}"], MSG_CLASS_3),
    ([f"--unknown={SECRET_URL}"], MSG_CLASS_3),
    (["--log-level", SECRET_URL], MSG_CLASS_5),
    (["--health-port", SECRET_URL], MSG_CLASS_6),
    (
        [f"--dry-run={SECRET_URL}"],
        "flag --dry-run: value must be a boolean (true, false, t, f, 1, 0)",
    ),
    ([f"--nodry-run={SECRET_URL}"], "flag --nodry-run does not take a value"),
    ([SECRET_URL], MSG_CLASS_9),
    (["--dry-run", SECRET_URL], MSG_CLASS_9),
    (["--", SECRET_URL], MSG_CLASS_10),
)


@pytest.mark.parametrize(("argv", "expected_msg"), _SECRET_POSITION_CASES)
def test_secret_url_is_never_echoed_in_any_cli_error_position(
    argv: list[str],
    expected_msg: str,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Arrange
    expected = (EXIT_CONFIG_ERROR, "", _expected_stderr(expected_msg), 0)

    # Act
    actual = _run_main_capturing(argv, capsys, monkeypatch)

    # Assert
    assert actual == expected


# ---------------------------------------------------------------------------
# Class 11 defensive fallback for unexpected flags.Error / ValueError shapes
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "exc",
    [
        absl_flags.IllegalFlagValueError("flag --unexpected=SECRET: bad"),
        absl_flags.Error("unexpected absl error carrying SECRET"),
        ValueError("unexpected value error carrying SECRET"),
    ],
)
def test_unexpected_absl_or_value_error_maps_to_value_free_class_11_fallback(
    exc: absl_flags.Error | ValueError,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Arrange
    def raise_unexpected(
        _self: absl_flags.FlagValues,
        _argv: Sequence[str],
        *,
        known_only: bool = False,
    ) -> list[str]:
        _ = known_only
        raise exc

    monkeypatch.setattr(absl_flags.FlagValues, "__call__", raise_unexpected)

    # Act
    message = _parse_error_message([])

    # Assert
    assert message == MSG_CLASS_11
