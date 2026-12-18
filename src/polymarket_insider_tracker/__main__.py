"""CLI entry point for Polymarket Insider Tracker.

This module provides the main entry point for running the tracker
from the command line.

Usage:
    python -m polymarket_insider_tracker [options]
"""

from __future__ import annotations

import asyncio
import contextlib
import functools
import logging
import logging.config
import os
import re
import sys
from collections.abc import Callable, Mapping, Sequence
from types import TracebackType
from typing import NoReturn, Protocol, runtime_checkable

from pydantic import ValidationError

from polymarket_insider_tracker import __version__
from polymarket_insider_tracker.cli_flags import (
    PROG_NAME,
    CliUsageError,
    LogLevelName,
    ParsedCliFlags,
    parse_cli_flags,
    render_help_text,
)
from polymarket_insider_tracker.config import (
    Settings,
    clear_settings_cache,
    get_settings,
)
from polymarket_insider_tracker.config_summary import print_config_summary
from polymarket_insider_tracker.pipeline import Pipeline, PipelineState
from polymarket_insider_tracker.redaction import (
    FAILSAFE_EXCEPTION_MESSAGE,
    MASK,
    redact_argument,
    redact_exception_message,
    redact_text,
)
from polymarket_insider_tracker.shutdown import GracefulShutdown, wait_bounded

# Application info
APP_NAME = "Polymarket Insider Tracker"
APP_VERSION = __version__

# Exit codes
EXIT_SUCCESS = 0
EXIT_ERROR = 1
EXIT_CONFIG_ERROR = 2
EXIT_INTERRUPTED = 130
EXIT_BROKEN_PIPE = 141


def configure_logging(level: str) -> None:
    """Configure structured logging for the application.

    Args:
        level: Logging level string (DEBUG, INFO, etc.)
    """
    config = {
        "version": 1,
        "disable_existing_loggers": False,
        # The filter guards the handler, not a logger: logger-level filters do
        # not run for records propagated from other loggers, so only the
        # handler position covers pipeline, ingestor, alerter, and third-party
        # (httpx/web3) records with one shared boundary.
        "filters": {
            "redact": {"()": _RedactingLogFilter},
        },
        "formatters": {
            "standard": {
                "format": "%(asctime)s [%(levelname)s] %(name)s: %(message)s",
                "datefmt": "%Y-%m-%d %H:%M:%S",
            },
            "detailed": {
                "format": (
                    "%(asctime)s [%(levelname)s] %(name)s (%(filename)s:%(lineno)d): %(message)s"
                ),
                "datefmt": "%Y-%m-%d %H:%M:%S",
            },
        },
        "handlers": {
            "console": {
                "class": "logging.StreamHandler",
                "level": level,
                "formatter": "detailed" if level == "DEBUG" else "standard",
                "stream": "ext://sys.stdout",
                "filters": ["redact"],
            },
        },
        "root": {
            "level": level,
            "handlers": ["console"],
        },
        # Quieter logging for noisy libraries
        "loggers": {
            "httpx": {"level": "WARNING"},
            "httpcore": {"level": "WARNING"},
            "web3": {"level": "WARNING"},
            "urllib3": {"level": "WARNING"},
        },
    }
    logging.config.dictConfig(config)


def print_banner() -> None:
    """Print the application startup banner."""
    banner = f"""
╔══════════════════════════════════════════════════════════════╗
║                                                              ║
║   {APP_NAME:^56}   ║
║   {"v" + APP_VERSION:^56}   ║
║                                                              ║
╚══════════════════════════════════════════════════════════════╝
"""
    print(banner)


def _format_error_field(loc: tuple[int | str, ...]) -> str:
    return ".".join(str(part) for part in loc)


def _sanitized_validation_message(msg: str) -> str:
    """Render a config-validation diagnostic without echoing raw input.

    Pydantic and ``urlsplit`` error text interpolates the supplied value
    (netloc/userinfo/path), which may carry a credential. The diagnostic keeps
    the safe failure class but never the raw input or the raw exception message.
    """
    lowered = msg.lower()
    if _is_host_component_failure(lowered):
        return "invalid host component: contains characters rejected by URL normalization"
    return _classified_validation_message(lowered)


def _classified_validation_message(lowered: str) -> str:
    """Map the failure class to its safe message without echoing the value.

    Hostname/port markers run before the scheme table: the field name inside
    a message like ``REDIS_URL has an invalid port`` would otherwise match
    the ``redis`` scheme marker and mislabel the failure as a scheme error.
    """
    direct = _direct_marker_message(lowered)
    if direct is not None:
        return direct
    scheme_message = _scheme_failure_message(lowered)
    if scheme_message is not None:
        return scheme_message
    return _url_shape_validation_message(lowered)


_NON_SCHEME_VALIDATION_MESSAGES: tuple[tuple[str, str], ...] = (
    ("hostname", "must include a valid hostname"),
    ("port", "has an invalid port"),
)


def _direct_marker_message(lowered: str) -> str | None:
    """Hostname/port markers map one-to-one to their safe message."""
    for marker, message in _NON_SCHEME_VALIDATION_MESSAGES:
        if marker in lowered:
            return message
    return None


def _url_shape_validation_message(lowered: str) -> str:
    """Database, generic URL, and fallback messages without echoing the value."""
    if _is_database_url_failure(lowered):
        return "is not a valid PostgreSQL URL"
    if "url" in lowered and ("valid" in lowered or "scheme" in lowered):
        return "is not a valid URL"
    return "has an invalid value"


def _is_host_component_failure(lowered: str) -> bool:
    """URL normalization rejected the host component carrying the raw value."""
    return "nfkc" in lowered or "invalid characters" in lowered or "netloc" in lowered


_SCHEME_FAILURE_MESSAGES: tuple[tuple[str, str], ...] = (
    ("nested", "malformed nested scheme in its host component"),
    ("redis", "must start with redis://"),
    ("websocket", "must start with ws:// or wss://"),
    ("ws://", "must start with ws:// or wss://"),
    ("wss://", "must start with ws:// or wss://"),
)


def _scheme_failure_message(lowered: str) -> str | None:
    """The safe scheme expectation, or None when the message is not scheme-shaped."""
    for marker, message in _SCHEME_FAILURE_MESSAGES:
        if marker in lowered:
            return message
    if "http" in lowered and "endpoint" in lowered:
        return "must be an HTTP(S) endpoint"
    return None


def _is_database_url_failure(lowered: str) -> bool:
    """The message is about the PostgreSQL URL shape, not its secret value."""
    return "database" in lowered and ("valid" in lowered or "postgresql" in lowered)


def _print_validation_errors(exc: ValidationError) -> None:
    print("Configuration validation failed:", file=sys.stderr)
    for error in exc.errors():
        field = _format_error_field(error["loc"])
        msg = _sanitized_validation_message(str(error["msg"]))
        if field == "DETECTOR_DEDUP_WINDOW_SECONDS" and error["type"] == "greater_than":
            msg = "Input should be greater than 0"
        print(f"  {field}: {msg}", file=sys.stderr)


def _validate_health_port(health_port: int | None) -> bool:
    if health_port is None:
        return True
    return 1 <= health_port <= 65535


def _build_settings_loader(
    health_port: int | None,
    log_level: LogLevelName | None,
    dry_run: bool | None,
) -> functools.partial[Settings]:
    loader: functools.partial[Settings] = functools.partial(Settings)
    if health_port is not None:
        loader = functools.partial(loader, HEALTH_PORT=health_port)
    if log_level is not None:
        loader = functools.partial(loader, LOG_LEVEL=log_level)
    if dry_run is not None:
        loader = functools.partial(loader, DRY_RUN=dry_run)
    return loader


def _load_settings(
    health_port: int | None,
    log_level: LogLevelName | None,
    dry_run: bool | None,
) -> Settings:
    clear_settings_cache()
    loader = _build_settings_loader(health_port, log_level, dry_run)
    if loader.keywords:
        return loader()
    return get_settings()


def validate_config(
    health_port: int | None = None,
    *,
    log_level: LogLevelName | None = None,
    dry_run: bool | None = None,
) -> Settings | None:
    """Validate and load configuration.

    CLI overrides are passed directly into ``Settings(**overrides)`` so valid
    flags take precedence over invalid process-environment or ``.env`` values
    before field validation runs.

    Args:
        health_port: Optional CLI override for health port.
        log_level: Optional CLI override for logging level.
        dry_run: Optional CLI override for dry-run mode.

    Returns:
        Settings instance if valid, None if invalid.
    """
    if not _validate_health_port(health_port):
        print("Configuration validation failed:", file=sys.stderr)
        print(
            f"  health_port: Port must be between 1 and 65535, got {health_port}",
            file=sys.stderr,
        )
        return None
    try:
        return _load_settings(health_port, log_level, dry_run)
    except ValidationError as e:
        _print_validation_errors(e)
        return None


def run_config_check(settings: Settings) -> int:
    """Run configuration check and exit.

    Args:
        settings: Validated settings.

    Returns:
        Exit code (0 for success).
    """
    print("Configuration is valid! Offline syntax and structure checks passed.")
    print(
        "Note: --config-check validates syntax and configuration only; runtime readiness"
        " requires reachable PostgreSQL, Redis, and trade acquisition sources."
    )
    print()
    print_config_summary(settings)

    # Test component availability
    print("Checking component availability...")

    # Check Discord
    if settings.discord.enabled:
        print("  Discord: configured")
    else:
        print("  Discord: not configured")

    # Check Telegram
    if settings.telegram.enabled:
        print("  Telegram: configured")
    else:
        print("  Telegram: not configured")

    return EXIT_SUCCESS


def _build_wait_tasks(shutdown: GracefulShutdown, pipeline: Pipeline) -> list[asyncio.Task[object]]:
    tasks: list[asyncio.Task[object]] = [asyncio.create_task(shutdown.wait())]
    if pipeline.stop_event is not None:
        tasks.append(asyncio.create_task(pipeline.stop_event.wait()))
    return tasks


async def _wait_for_stop_or_shutdown(shutdown: GracefulShutdown, pipeline: Pipeline) -> None:
    tasks = _build_wait_tasks(shutdown, pipeline)
    _, pending = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
    for task in pending:
        task.cancel()
    await asyncio.gather(*pending, return_exceptions=True)


def _exit_code_for_pipeline(pipeline: Pipeline) -> int:
    # Only a terminal pipeline failure is exit 1; recoverable per-trade or metadata
    # errors counted in stats must not turn a graceful shutdown into a failure.
    if pipeline.state == PipelineState.ERROR:
        return EXIT_ERROR
    return EXIT_SUCCESS


class _SingleStopGuard:
    """Exactly one pipeline.stop() attempt across the explicit path and shutdown cleanup.

    ``run_pipeline`` stops the pipeline under the shutdown timeout and the registered
    cleanup callback would otherwise stop it again under a second, fresh timeout —
    doubling the worst-case shutdown time. Whichever path runs first consumes the one
    attempt; the other returns immediately (also after a timed-out, abandoned attempt).
    """

    def __init__(self, pipeline: Pipeline) -> None:
        self._pipeline = pipeline
        self._attempted = False

    async def stop(self) -> None:
        if self._attempted:
            return
        self._attempted = True
        await self._pipeline.stop()


async def _stop_pipeline_within(stopper: _SingleStopGuard, timeout: float) -> bool:
    """Stop the pipeline, bounded by the shutdown timeout; True means it finished.

    The deadline holds even when the stop coroutine suppresses cancellation: the
    attempt is abandoned at the deadline and reported as a timeout regardless of
    whether it later completes on its own.
    """
    if await wait_bounded(stopper.stop(), timeout):
        return True
    logging.getLogger(__name__).error(
        "Graceful pipeline stop exceeded the %.1fs shutdown timeout", timeout
    )
    return False


class _RedactingLogFilter(logging.Filter):
    """Scrub rendered log records so tracebacks cannot re-emit URL secrets.

    ``logger.exception`` renders the exception chain and traceback from the raw
    exception object even when the message argument is pre-sanitized. The
    filter rewrites the record's message arguments and, when an exception is
    attached, replaces the exception with a sanitized clone whose messages and
    notes are redacted text (non-string arguments become the placeholder) and
    whose traceback frames are dropped, so formatters render only safe text.

    ``configure_logging`` installs the filter on the console handler because a
    logger-level filter never runs for records propagated from other loggers;
    only the handler position makes the scrub a shared fail-closed boundary
    for every application and third-party logger.
    """

    def filter(self, record: logging.LogRecord) -> bool:
        _redact_record_message(record)
        _redact_record_args(record)
        _redact_record_exc_info(record)
        _keep_record_formattable(record)
        return True


def _redact_record_message(record: logging.LogRecord) -> None:
    """Scrub the record's message object so no shape can carry a raw secret.

    A string keeps its redacted text. An exception logged directly as the
    message renders through the fail-closed exception renderer, because
    ``str()`` on it would interpolate raw arguments first. Any other object
    follows the shared argument policy: safe scalars stay readable and
    containers become the placeholder.
    """
    msg = record.msg
    if isinstance(msg, str):
        record.msg = redact_text(msg)
    elif isinstance(msg, BaseException):
        record.msg = redact_exception_message(msg)
    else:
        record.msg = redact_argument(msg)


def _redact_record_args(record: logging.LogRecord) -> None:
    """Scrub %-style arguments through the shared fail-closed argument policy.

    Numbers, booleans, and ``None`` survive unchanged so numeric format
    specifiers (``%d``, ``%.1f``) keep rendering at the shared handler
    boundary; containers and bytes become the deterministic placeholder.

    ``LogRecord`` unwraps a sole nonempty argument into ``record.args`` for
    every ``collections.abc.Mapping``, not only a concrete ``dict``, so the
    mapping branch tests the same abstract class the standard library tests.
    Testing ``dict`` instead let ordinary standard-library mappings —
    ``UserDict``, ``ChainMap``, ``MappingProxyType`` — pass the boundary
    untouched and render their keys and values verbatim.
    """
    if isinstance(record.args, tuple):
        record.args = tuple(map(redact_argument, record.args))
    elif isinstance(record.args, Mapping):
        record.args = _redacted_mapping_args(record.msg, record.args)


# One %-conversion that does not open a ``%(name)`` mapping key; ``%%``
# literals are consumed before the scan so they can never look like one.
_POSITIONAL_CONVERSION_PATTERN = re.compile(r"%[^%(]|%$")


class _MaskedPositionalMapping(dict[str, object]):
    """A positional mapping argument that renders only as the placeholder.

    ``LogRecord`` unwraps a sole nonempty mapping into ``record.args`` even
    when the format string consumes it positionally, so the container itself
    would render through ``%s``. Every rendering path — ``str``/``repr`` for
    a positional conversion, key lookup for a residual named reference —
    yields the placeholder, keeping the record emitting without exposing
    keys or values.

    The mapping stays empty so no original key or value survives the
    collapse, and is deliberately truthy because ``getMessage`` interpolates
    only ``if self.args``: an empty container that reports itself falsy is
    skipped entirely and the console prints the unsubstituted format string
    instead of this placeholder.
    """

    def __bool__(self) -> bool:
        return True

    def __str__(self) -> str:
        return MASK

    def __repr__(self) -> str:
        return MASK

    def __missing__(self, key: str) -> object:
        return MASK


def _redacted_mapping_args(msg: object, args: Mapping[str, object]) -> dict[str, object]:
    """A named-interpolation mapping keeps redacted values; a positional dict collapses.

    ``LogRecord`` gives a genuine ``%(name)s`` mapping and a sole nonempty
    dict passed to a positional ``%s`` the same ``record.args`` shape; only
    the format string tells them apart. Any positional conversion renders
    the container itself, so the dict must collapse to the placeholder like
    every other container argument — its keys can carry a secret too, and
    named formatting never renders keys.
    """
    if _has_positional_conversion(msg):
        return _MaskedPositionalMapping()
    return {key: redact_argument(value) for key, value in args.items()}


def _has_positional_conversion(msg: object) -> bool:
    """True when the format string renders any conversion not keyed by ``%(name)``."""
    if not isinstance(msg, str):
        return False
    return _POSITIONAL_CONVERSION_PATTERN.search(msg.replace("%%", "")) is not None


def _keep_record_formattable(record: logging.LogRecord) -> None:
    """Scrubbing an argument must never cost the record its emission.

    A placeholder is text, so a format string that types its conversion
    (``%(attempts)d`` over a collapsed container, ``%d`` over a masked bytes
    argument) can no longer interpolate, and the unhandled error inside
    ``getMessage`` would drop the record at the shared handler rather than
    log it. Dropping the unrenderable arguments keeps the record's own
    redacted format string as the diagnostic, which emits for every format;
    a record that still renders is left exactly as scrubbed.
    """
    if record.args is None:
        return
    try:
        record.getMessage()
    except Exception:
        # Any rendering failure, not one anticipated type: the guard exists
        # precisely because the failing conversion cannot be enumerated.
        record.args = None


def _redact_record_exc_info(record: logging.LogRecord) -> None:
    """Replace the attached exception with its sanitized clone and no frames.

    ``logging.Formatter`` caches its rendered traceback on ``record.exc_text``
    and every later handler reuses that cache verbatim, so a record already
    formatted by an earlier unguarded handler would re-emit the raw rendering
    past the sanitized clone. The cache is always discarded: with ``exc_info``
    present the console formatter rebuilds it from the sanitized clone, and a
    preformatted exception-only record deliberately keeps its message while
    the unsanitizable cached exception text is withheld.
    """
    if record.exc_text:
        record.exc_text = None
    if record.exc_info and record.exc_info[0] is not None:
        # The stubs type ``exc_info`` as a paired tuple, but callers may log
        # ``(Type, None, None)``; the wider shape is kept exactly as before.
        setattr(record, _EXC_INFO_ATTR, _sanitized_exc_info(record.exc_info))


_EXC_INFO_ATTR = "exc_info"
_STATUS_ATTR = "status"
_ExcInfo = tuple[type[BaseException] | None, BaseException | None, TracebackType | None]


def _sanitized_exc_info(exc_info: _ExcInfo) -> _ExcInfo:
    """Clone the exception graph with redacted messages, preserving types."""
    exc_type, exc_value, _traceback = exc_info
    if exc_value is None:
        return (exc_type, exc_value, None)
    return (exc_type, _failsafe_sanitized_exception(exc_value), None)


def _failsafe_sanitized_exception(exc: BaseException) -> BaseException:
    """Sanitization must never turn an error report into a new uncontrolled error.

    A pathological exception object (for example a raising ``args``
    property) could otherwise crash the shared logging handler and suppress
    the record entirely; the fully masked placeholder keeps the record
    emitting without re-rendering any input bytes.
    """
    try:
        return _sanitized_exception(exc)
    except Exception:
        return RuntimeError(FAILSAFE_EXCEPTION_MESSAGE)


def _sanitized_exception(exc: BaseException) -> BaseException:
    """A sanitized clone of the whole cause/context graph, cycle- and sharing-safe.

    Cause and context links may legally form cycles (a self-cause, a mutual
    context pair from an ordinary catch → wrap → re-raise-original sequence)
    or share one node between ``__cause__`` and ``__context__``. Identity
    memoization clones every reachable node exactly once, and an iterative
    second pass re-links the clones, so traversal always terminates, a
    shared node stays shared instead of expanding twice, and no chain depth
    can exhaust the interpreter stack — Python's own traceback formatter
    accepts these graphs and the sanitizer must too.
    """
    originals = _exception_graph(exc)
    clones = {id(node): _sanitized_node(node) for node in originals}
    for node in originals:
        _link_clone(clones, node)
    return clones[id(exc)]


def _exception_graph(exc: BaseException) -> list[BaseException]:
    """Every exception reachable through cause/context links, each exactly once."""
    ordered: list[BaseException] = []
    seen: set[int] = set()
    pending = [exc]
    while pending:
        node = pending.pop()
        if id(node) in seen:
            continue
        seen.add(id(node))
        ordered.append(node)
        pending.extend(_linked_nodes(node))
    return ordered


def _linked_nodes(node: BaseException) -> list[BaseException]:
    """The node's present cause/context links, ready for traversal."""
    return [link for link in (node.__cause__, node.__context__) if link is not None]


def _sanitized_node(exc: BaseException) -> BaseException:
    """One node's clone with redacted message and notes, links not yet attached."""
    clone = _clone_with_redacted_message(exc)
    _copy_redacted_notes(clone, exc)
    return clone


def _link_clone(clones: dict[int, BaseException], node: BaseException) -> None:
    """Attach the memoized cause/context clones, mirroring the original links."""
    clone = clones[id(node)]
    clone.__cause__ = _linked_clone(clones, node.__cause__)
    clone.__context__ = _linked_clone(clones, node.__context__)
    clone.__suppress_context__ = node.__suppress_context__


def _linked_clone(
    clones: dict[int, BaseException], link: BaseException | None
) -> BaseException | None:
    if link is None:
        return None
    return clones[id(link)]


def _copy_redacted_notes(clone: BaseException, exc: BaseException) -> None:
    """Copy exception notes as redacted text; non-string notes become the placeholder."""
    notes = getattr(exc, "__notes__", None)
    if not notes:
        return
    for note in list(notes):
        clone.add_note(_redacted_note(note))


def _redacted_note(note: object) -> str:
    """One exception note as safe text; only strings have redactable structure."""
    if isinstance(note, str):
        return redact_text(note)
    return "***"


def _clone_with_redacted_message(exc: BaseException) -> BaseException:
    """Clone ``exc`` with redacted positional message arguments.

    ``TradesSourceError`` subclasses take keyword-only ``status``/``kind``/
    ``reason``, so a blind positional rebuild always raises and would lose the
    clone; such constructor shapes fall back to plain redacted text instead of
    a misleading same-type claim.
    """
    redacted_args = tuple(redact_argument(arg) for arg in exc.args)
    try:
        clone = type(exc)(*redacted_args)
    except Exception:
        return _fallback_sanitized_error(exc)
    _carry_status(clone, exc)
    return clone


def _fallback_sanitized_error(exc: BaseException) -> BaseException:
    """A plain error carrying only redacted text when the type resists cloning.

    The fallback renders through the fail-closed exception renderer, never
    ``str(exc)`` directly: stringifying the original would re-emit bytes or
    container arguments verbatim inside the sanitized clone's message. The
    raw original is never attached to the clone — the graph link pass wires
    sanitized clones only.
    """
    return RuntimeError(redact_exception_message(exc))


@runtime_checkable
class _StatusCarrier(Protocol):
    """An exception exposing a mutable ``status`` attribute."""

    status: object


def _carry_status(clone: BaseException, exc: BaseException) -> None:
    """Copy a ``status`` attribute onto the sanitized clone when present."""
    if isinstance(exc, _StatusCarrier) and exc.status is not None:
        _set_cloned_status(clone, exc)


def _set_cloned_status(clone: BaseException, exc: _StatusCarrier) -> None:
    """Copy the status attribute without disturbing the clone's type."""
    with contextlib.suppress(AttributeError, TypeError):
        # The clone may be built without ``status`` (set after construction on
        # the original), so the attribute is created rather than only updated.
        setattr(clone, _STATUS_ATTR, exc.status)


async def run_pipeline(
    settings: Settings,
    dry_run: bool,
    shutdown_timeout: float = 30.0,
    *,
    pipeline_factory: Callable[..., Pipeline] = Pipeline,
) -> int:
    """Run the main pipeline with graceful shutdown handling.

    Args:
        settings: Application settings.
        dry_run: Whether to skip sending alerts.
        shutdown_timeout: Maximum time to wait for graceful shutdown; a stop or cleanup
            that exceeds it is abandoned and the process exits with code 1.
        pipeline_factory: Pipeline constructor, replaceable for lifecycle tests.

    Returns:
        Exit code.
    """
    logger = logging.getLogger(__name__)
    logger.addFilter(_RedactingLogFilter())
    shutdown = GracefulShutdown(timeout=shutdown_timeout)

    try:
        async with shutdown:
            pipeline = pipeline_factory(settings, dry_run=dry_run)

            # Register pipeline cleanup; the guard makes the explicit stop below and
            # this callback one single attempt under one shutdown deadline.
            stopper = _SingleStopGuard(pipeline)
            shutdown.register_cleanup(stopper.stop)

            logger.info("Starting pipeline...")
            await pipeline.start()

            logger.info("Pipeline running. Press Ctrl+C to stop.")

            await _wait_for_stop_or_shutdown(shutdown, pipeline)

            logger.info("Shutdown signal received, stopping pipeline...")
            stopped_in_time = await _stop_pipeline_within(stopper, shutdown_timeout)

        if not stopped_in_time:
            return EXIT_ERROR
        return _exit_code_for_pipeline(pipeline)
    except KeyboardInterrupt:
        logger.info("Interrupted by user")
        return EXIT_INTERRUPTED
    except Exception as e:
        logger.exception("Pipeline failed: %s", redact_exception_message(e))
        return EXIT_ERROR


def apply_cli_overrides(settings: Settings, parsed: ParsedCliFlags) -> None:
    """Fold parsed CLI overrides into the one effective configuration (FR-004).

    Runtime behavior and every summary path read the same settings afterwards, so
    an override can never apply to one and not the other.
    """
    if parsed.dry_run is not None:
        settings.dry_run = parsed.dry_run
    if parsed.log_level is not None:
        settings.log_level = parsed.log_level
    if parsed.health_port is not None:
        settings.health_port = parsed.health_port


def _redirect_stdout_to_devnull() -> None:
    """Redirect stdout's OS descriptor to os.devnull so shutdown flush stays silent."""
    try:
        stdout_fd = sys.stdout.fileno()
    except (AttributeError, OSError, ValueError):
        return
    devnull_fd = os.open(os.devnull, os.O_WRONLY)
    try:
        os.dup2(devnull_fd, stdout_fd)
    finally:
        os.close(devnull_fd)


def _exit_broken_pipe() -> NoReturn:
    _redirect_stdout_to_devnull()
    sys.exit(EXIT_BROKEN_PIPE)


def _write_stdout_and_exit(text: str) -> NoReturn:
    try:
        sys.stdout.write(text)
        sys.stdout.flush()
    except BrokenPipeError:
        _exit_broken_pipe()
    sys.exit(EXIT_SUCCESS)


def _run_config_check_and_exit(settings: Settings) -> NoReturn:
    try:
        print_banner()
        exit_code = run_config_check(settings)
        sys.stdout.flush()
    except BrokenPipeError:
        _exit_broken_pipe()
    sys.exit(exit_code)


def _parse_or_exit(argv: Sequence[str] | None) -> ParsedCliFlags:
    raw_argv: Sequence[str] = sys.argv[1:] if argv is None else argv
    try:
        parsed = parse_cli_flags(raw_argv)
    except CliUsageError as exc:
        print(f"{PROG_NAME}: error: {exc}", file=sys.stderr)
        print(f"Run '{PROG_NAME} --help' for usage.", file=sys.stderr)
        sys.exit(EXIT_CONFIG_ERROR)
    if parsed.help:
        _write_stdout_and_exit(render_help_text())
    if parsed.version:
        _write_stdout_and_exit(f"{PROG_NAME} {APP_VERSION}\n")
    return parsed


def _run_main(argv: Sequence[str] | None) -> NoReturn:
    parsed = _parse_or_exit(argv)

    # Validate configuration with CLI overrides taking precedence over env/.env
    settings = validate_config(
        health_port=parsed.health_port,
        log_level=parsed.log_level,
        dry_run=parsed.dry_run,
    )
    if settings is None:
        sys.exit(EXIT_CONFIG_ERROR)

    apply_cli_overrides(settings, parsed)
    configure_logging(settings.log_level)

    # Config check mode
    if parsed.config_check:
        _run_config_check_and_exit(settings)

    # Print banner and config summary
    print_banner()
    print_config_summary(settings)

    # Run pipeline
    exit_code = asyncio.run(run_pipeline(settings, settings.dry_run))
    sys.exit(exit_code)


def main(argv: Sequence[str] | None = None) -> NoReturn:
    """Main entry point for the CLI.

    Args:
        argv: Command line arguments (defaults to sys.argv[1:]).
    """
    try:
        _run_main(argv)
    except KeyboardInterrupt:
        sys.exit(EXIT_INTERRUPTED)


if __name__ == "__main__":
    main()
