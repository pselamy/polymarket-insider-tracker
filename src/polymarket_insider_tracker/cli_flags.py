"""Isolated absl-py CLI flag parser for polymarket-insider-tracker.

Uses an isolated ``absl.flags.FlagValues`` copy without importing ``absl.app``
or ``absl.logging`` so global ``FLAGS`` stays clean, ``ABSLHandler`` is never
attached, and all CLI usage diagnostics remain value-free.
"""

from __future__ import annotations

import copy
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Literal

from absl import flags

PROG_NAME = "polymarket-insider-tracker"

LogLevelName = Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"]

_LOG_LEVEL_MAP: dict[str, LogLevelName] = {
    "DEBUG": "DEBUG",
    "INFO": "INFO",
    "WARNING": "WARNING",
    "ERROR": "ERROR",
    "CRITICAL": "CRITICAL",
}

_VALUE_FLAGS: frozenset[str] = frozenset({"--log-level", "--health-port"})
_BOOLEAN_CANONICAL_NAMES: tuple[str, ...] = ("help", "version", "config-check", "dry-run")

_BANNED_VALUE_SENTINEL = "--__banned_value_sentinel__"
_INVALID_FLAG_SENTINEL = "--__invalid_flag_sentinel__"

_MSG_FLAGFILE = "unsupported flag --flagfile (configure via environment variables or .env)"
_MSG_UNDEFOK = "unsupported flag --undefok"
_MSG_UNKNOWN = (
    "unknown flag (supported flags: -h, --help, --version, --config-check, "
    "--log-level, --dry-run, --nodry-run, --health-port)"
)
_MSG_LOG_LEVEL = (
    "flag --log-level: value must be one of DEBUG, INFO, WARNING, ERROR, CRITICAL (case-sensitive)"
)
_MSG_HEALTH_PORT = "flag --health-port: value must be a base-10 integer between 1 and 65535"
_MSG_POSITIONAL = "unexpected positional argument (this command accepts options only)"
_MSG_DOUBLE_DASH = "unexpected '--' separator (this command accepts options only)"
_MSG_FALLBACK = "invalid command-line arguments"

_HELP_TEXT = """\
Usage: polymarket-insider-tracker [OPTIONS]
   or: python -m polymarket_insider_tracker [OPTIONS]

Monitor public Polymarket trades for size anomalies, niche-market context,
and wallet observations.

Options:
  -h, --help
      Show this help message and exit.
      Env: none | Default: false

  --version
      Show program version and exit (without loading configuration).
      Env: none | Default: false

  --config-check
      Validate offline configuration syntax, print a redacted summary,
      and exit without starting the pipeline or contacting external
      services.
      Env: none | Default: false

  --log-level <DEBUG|INFO|WARNING|ERROR|CRITICAL>
      Override logging level (case-sensitive).
      Env: LOG_LEVEL | Default: INFO

  --dry-run, --nodry-run
      Run pipeline without sending alerts or writing Redis deduplication
      keys. Use --nodry-run (or --dry-run=false) to override DRY_RUN=true.
      Env: DRY_RUN | Default: false

  --health-port <1-65535>
      Override HTTP port for /live, /ready, /health, and /metrics.
      Env: HEALTH_PORT | Default: 8080

Precedence:
  CLI flag > environment variable (process environment > .env) > default.
  Value flags (--log-level, --health-port) accept --flag VALUE or
  --flag=VALUE. Boolean flags accept --flag, --no<flag>, or
  --flag=true|false (no space-separated value). No sub-commands or
  positional arguments are accepted.

Exit Codes:
  0      Success (graceful shutdown, --config-check passed, --help, --version)
  1      Runtime error (unhandled exception, worker crash, health bind
         failure, or shutdown timeout)
  2      Configuration or CLI usage error (invalid/unknown flag, unexpected
         positional argument, or failed settings validation)
  130    Interrupted by user (SIGINT / KeyboardInterrupt before graceful
         shutdown, or second SIGINT during shutdown)
  141    Broken output pipe (downstream stdout closed early; 128 + SIGPIPE)
  143    Terminated by SIGTERM (second SIGTERM during shutdown, or SIGTERM
         before signal handlers are installed)
  128+N  Other unhandled OS signal N (standard POSIX termination status)

Examples:
  polymarket-insider-tracker
  polymarket-insider-tracker --config-check
  polymarket-insider-tracker --dry-run
  polymarket-insider-tracker --log-level DEBUG --health-port 8080
  DETECTOR_ALERT_THRESHOLD=0.40 polymarket-insider-tracker --dry-run
"""

_BannedDirective = Literal["flagfile", "undefok"]


class CliUsageError(Exception):
    """Value-free CLI usage error carrying an exact contract §5.1 Class 1-11 message."""


@dataclass(frozen=True)
class ParsedCliFlags:
    """Typed result of parsing CLI arguments with ``parse_cli_flags``."""

    help: bool = False
    version: bool = False
    config_check: bool = False
    log_level: LogLevelName | None = None
    dry_run: bool | None = None
    health_port: int | None = None


class _EarlyHelp(Exception):
    """Internal signal raised eagerly when ``-h``/``--help`` parses true."""


class _EarlyVersion(Exception):
    """Internal signal raised eagerly when ``--version`` parses true."""


class _EagerBoolParser(flags.BooleanParser):
    """Boolean parser that signals immediately when a flag evaluates to ``True``."""

    def __init__(self, signal_cls: type[Exception]) -> None:
        super().__init__()
        self._signal_cls = signal_cls

    def parse(self, argument: str | int) -> bool:
        value = super().parse(argument)
        if value:
            raise self._signal_cls()
        return value


class _Base10IntParser(flags.ArgumentParser[int]):
    """Parse base-10 integer strings using Python ``int()`` rules."""

    def parse(self, argument: str) -> int:
        return int(argument)


@dataclass(frozen=True)
class _FlagBundle:
    flag_values: flags.FlagValues
    config_check: flags.FlagHolder[bool]
    log_level: flags.FlagHolder[str | None]
    dry_run: flags.FlagHolder[bool | None]
    health_port: flags.FlagHolder[int | None]


def _build_template() -> _FlagBundle:
    fv = copy.deepcopy(flags.FLAGS)
    fv.remove_flag_values(list(fv))
    flags.DEFINE_flag(
        flags.Flag(
            _EagerBoolParser(_EarlyHelp),
            flags.ArgumentSerializer(),
            "help",
            False,
            "",
            short_name="h",
            boolean=True,
        ),
        flag_values=fv,
    )
    flags.DEFINE_flag(
        flags.Flag(
            _EagerBoolParser(_EarlyVersion),
            flags.ArgumentSerializer(),
            "version",
            False,
            "",
            boolean=True,
        ),
        flag_values=fv,
    )
    config_check = flags.DEFINE_boolean("config-check", False, "", flag_values=fv)
    log_level = flags.DEFINE_enum("log-level", None, list(_LOG_LEVEL_MAP), "", flag_values=fv)
    dry_run = flags.DEFINE_boolean("dry-run", None, "", flag_values=fv)
    health_port = flags.DEFINE(_Base10IntParser(), "health-port", None, "", flag_values=fv)
    return _FlagBundle(
        flag_values=fv,
        config_check=config_check,
        log_level=log_level,
        dry_run=dry_run,
        health_port=health_port,
    )


_TEMPLATE: _FlagBundle = _build_template()


@dataclass(frozen=True)
class _PreparseResult:
    normalized: list[str]
    saw_double_dash: bool
    first_banned_directive: _BannedDirective | None


def _matches_directive(token: str, directive: str) -> bool:
    return token in {f"--{directive}", f"-{directive}"} or token.startswith(
        (f"--{directive}=", f"-{directive}=")
    )


def _banned_directive_kind(token: str) -> _BannedDirective | None:
    if _matches_directive(token, "flagfile"):
        return "flagfile"
    if _matches_directive(token, "undefok"):
        return "undefok"
    return None


def _is_forbidden_flag_token(token: str) -> bool:
    if token in {"--h", "--noh"} or token.startswith(("--h=", "--noh=")):
        return True
    return token.startswith("-") and not token.startswith("--") and token not in {"-", "-h"}


def _normalize_standalone_token(
    token: str,
    banned: _BannedDirective | None,
) -> tuple[str, bool]:
    """Return ``(normalized_token, expects_value_next)`` for a standalone pre-``--`` token."""
    if banned is not None:
        return (f"--__banned_{banned}_sentinel__", False)
    if token in _VALUE_FLAGS:
        return (token, True)
    if _is_forbidden_flag_token(token):
        return (_INVALID_FLAG_SENTINEL, False)
    return (token, False)


@dataclass
class _Stage1State:
    normalized: list[str]
    skip_next: bool = False
    first_banned: _BannedDirective | None = None

    def record_value_token(self, token: str, banned: _BannedDirective | None) -> None:
        self.normalized.append(_BANNED_VALUE_SENTINEL if banned is not None else token)
        self.skip_next = False

    def record_standalone_token(self, token: str, banned: _BannedDirective | None) -> None:
        if banned is not None and self.first_banned is None:
            self.first_banned = banned
        mapped, self.skip_next = _normalize_standalone_token(token, banned)
        self.normalized.append(mapped)

    def feed(self, token: str) -> None:
        banned = _banned_directive_kind(token)
        if self.skip_next:
            self.record_value_token(token, banned)
            return
        self.record_standalone_token(token, banned)


def _normalize_argv(argv: Sequence[str]) -> _PreparseResult:
    """Stage 1: split at ``--``, neutralize banned directives, and map forbidden forms."""
    state = _Stage1State(normalized=[])
    saw_double_dash = False
    for token in argv:
        if token == "--":
            saw_double_dash = True
            break
        state.feed(token)
    return _PreparseResult(
        normalized=state.normalized,
        saw_double_dash=saw_double_dash,
        first_banned_directive=state.first_banned,
    )


def _classify_unrecognized(first_banned: _BannedDirective | None) -> str:
    if first_banned == "flagfile":
        return _MSG_FLAGFILE
    if first_banned == "undefok":
        return _MSG_UNDEFOK
    return _MSG_UNKNOWN


def _classify_boolean_value(message: str) -> str:
    for name in _BOOLEAN_CANONICAL_NAMES:
        if message.startswith(f"flag --{name}="):
            return f"flag --{name}: value must be a boolean (true, false, t, f, 1, 0)"
    return _MSG_FALLBACK


def _classify_illegal_value(message: str) -> str:
    if message.startswith("flag --log-level="):
        return _MSG_LOG_LEVEL
    if message.startswith("flag --health-port="):
        return _MSG_HEALTH_PORT
    return _classify_boolean_value(message)


def _classify_missing_value(message: str) -> str:
    for flag_name in ("--log-level", "--health-port"):
        if message == f"Missing value for flag {flag_name}":
            return f"flag {flag_name} requires a value"
    return _MSG_FALLBACK


def _classify_negated_bool_value(message: str) -> str:
    for name in _BOOLEAN_CANONICAL_NAMES:
        if message.startswith(f"--no{name}="):
            return f"flag --no{name} does not take a value"
    return _MSG_FALLBACK


def _classify_parse_error(
    exc: flags.Error | ValueError,
    first_banned: _BannedDirective | None,
) -> str:
    if isinstance(exc, flags.UnrecognizedFlagError):
        return _classify_unrecognized(first_banned)
    if isinstance(exc, flags.IllegalFlagValueError):
        return _classify_illegal_value(str(exc))
    if isinstance(exc, flags.Error):
        return _classify_missing_value(str(exc))
    return _classify_negated_bool_value(str(exc))


def _parse_log_level(value: str | None) -> LogLevelName | None:
    if value is None:
        return None
    return _LOG_LEVEL_MAP[value]


def _run_stage2(bundle: _FlagBundle, preparsed: _PreparseResult) -> ParsedCliFlags | list[str]:
    try:
        return bundle.flag_values([PROG_NAME, *preparsed.normalized])
    except _EarlyHelp:
        return ParsedCliFlags(help=True)
    except _EarlyVersion:
        return ParsedCliFlags(version=True)
    except (flags.Error, ValueError) as exc:
        raise CliUsageError(_classify_parse_error(exc, preparsed.first_banned_directive)) from None


def parse_cli_flags(argv: Sequence[str]) -> ParsedCliFlags:
    """Parse CLI arguments using an isolated ``absl.flags.FlagValues`` copy."""
    preparsed = _normalize_argv(argv)
    bundle = copy.deepcopy(_TEMPLATE)
    stage2 = _run_stage2(bundle, preparsed)
    if isinstance(stage2, ParsedCliFlags):
        return stage2
    if preparsed.saw_double_dash:
        raise CliUsageError(_MSG_DOUBLE_DASH)
    if stage2[1:]:
        raise CliUsageError(_MSG_POSITIONAL)
    return ParsedCliFlags(
        config_check=bundle.config_check.value,
        log_level=_parse_log_level(bundle.log_level.value),
        dry_run=bundle.dry_run.value,
        health_port=bundle.health_port.value,
    )


def registered_flag_names() -> frozenset[str]:
    """Return the exact set of supported CLI option spellings derived from ``_TEMPLATE``."""
    names = {f"-{name}" if len(name) == 1 else f"--{name}" for name in _TEMPLATE.flag_values}
    names.add(f"--no{_TEMPLATE.dry_run.name}")
    return frozenset(names)


def render_help_text() -> str:
    """Return the exact 2,404-byte LF-terminated CLI help output."""
    return _HELP_TEXT
