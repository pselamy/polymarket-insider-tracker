"""Property-based tests for unconditional CLI-over-env precedence (#287)."""

from __future__ import annotations

import contextlib
import io
import os
import tempfile
from collections.abc import Generator, Mapping
from pathlib import Path

from hypothesis import given, settings
from hypothesis import strategies as st

from polymarket_insider_tracker.__main__ import EXIT_SUCCESS, main, validate_config
from polymarket_insider_tracker.cli_flags import LogLevelName

VALID_DATABASE_URL = "postgresql+psycopg://localhost/test"

_VALID_LOG_LEVELS: st.SearchStrategy[LogLevelName] = st.sampled_from(
    ("DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL")
)
_VALID_PORTS: st.SearchStrategy[int] = st.integers(min_value=1, max_value=65535)
_OUT_OF_RANGE_PORTS: st.SearchStrategy[int] = st.one_of(
    st.integers(min_value=-100_000, max_value=0),
    st.integers(min_value=65536, max_value=200_000),
)
_INVALID_LOG_LEVELS: st.SearchStrategy[str] = st.sampled_from(
    ("invalid", "debug", "info", "warn", "TRACE", "", "123", "DEBUG ")
)
_INVALID_DRY_RUNS: st.SearchStrategy[str] = st.sampled_from(
    ("maybe", "notabool", "2", "-1", "", "enabled", "disabled")
)
_INVALID_HEALTH_PORTS: st.SearchStrategy[str] = st.sampled_from(
    ("abc", "0", "-1", "65536", "99999", "", "8080.5", "0x1f90")
)
_SECRET_TOKENS: st.SearchStrategy[str] = st.from_regex(r"PRECPROP[A-Z0-9]{8,14}", fullmatch=True)


@contextlib.contextmanager
def _isolated_env_and_cwd(
    env_updates: Mapping[str, str | None],
    dotenv_lines: tuple[str, ...] = (),
) -> Generator[Path, None, None]:
    saved_cwd = Path.cwd()
    keys = ("DATABASE_URL", "LOG_LEVEL", "DRY_RUN", "HEALTH_PORT", *env_updates.keys())
    saved_env = {key: os.environ.get(key) for key in keys}
    with tempfile.TemporaryDirectory() as tmpdir:
        work_dir = Path(tmpdir)
        if dotenv_lines:
            (work_dir / ".env").write_text("\n".join(dotenv_lines) + "\n", encoding="utf-8")
        os.chdir(work_dir)
        try:
            _apply_env_updates(env_updates)
            yield work_dir
        finally:
            os.chdir(saved_cwd)
            _restore_env(saved_env)


def _apply_env_updates(env_updates: Mapping[str, str | None]) -> None:
    for key in ("LOG_LEVEL", "DRY_RUN", "HEALTH_PORT"):
        os.environ.pop(key, None)
    for key, value in env_updates.items():
        if value is None:
            os.environ.pop(key, None)
        else:
            os.environ[key] = value


def _restore_env(saved_env: Mapping[str, str | None]) -> None:
    for key, value in saved_env.items():
        if value is None:
            os.environ.pop(key, None)
        else:
            os.environ[key] = value


def _invoke_main_silently(argv: list[str]) -> tuple[int | str | None, str, str]:
    stdout_buf = io.StringIO()
    stderr_buf = io.StringIO()
    exit_code: int | str | None = None
    with contextlib.redirect_stdout(stdout_buf), contextlib.redirect_stderr(stderr_buf):
        try:
            main(argv)
        except SystemExit as exc:
            exit_code = exc.code
    return exit_code, stdout_buf.getvalue(), stderr_buf.getvalue()


@given(
    cli_level=_VALID_LOG_LEVELS,
    cli_dry_run=st.booleans(),
    cli_port=_VALID_PORTS,
    bad_env_level=_INVALID_LOG_LEVELS,
    bad_env_dry_run=_INVALID_DRY_RUNS,
    bad_env_port=_INVALID_HEALTH_PORTS,
    bad_dotenv_level=_INVALID_LOG_LEVELS,
    bad_dotenv_dry_run=_INVALID_DRY_RUNS,
    bad_dotenv_port=_INVALID_HEALTH_PORTS,
)
@settings(max_examples=40, deadline=None)
def test_valid_cli_overrides_always_beat_invalid_env_and_dotenv(
    cli_level: LogLevelName,
    cli_dry_run: bool,
    cli_port: int,
    bad_env_level: str,
    bad_env_dry_run: str,
    bad_env_port: str,
    bad_dotenv_level: str,
    bad_dotenv_dry_run: str,
    bad_dotenv_port: str,
) -> None:
    # Arrange
    dotenv = (
        f"DATABASE_URL={VALID_DATABASE_URL}",
        f"LOG_LEVEL={bad_dotenv_level}",
        f"DRY_RUN={bad_dotenv_dry_run}",
        f"HEALTH_PORT={bad_dotenv_port}",
    )
    env_updates: dict[str, str | None] = {
        "DATABASE_URL": None,
        "LOG_LEVEL": bad_env_level,
        "DRY_RUN": bad_env_dry_run,
        "HEALTH_PORT": bad_env_port,
    }

    # Act
    with _isolated_env_and_cwd(env_updates, dotenv):
        loaded = validate_config(
            health_port=cli_port,
            log_level=cli_level,
            dry_run=cli_dry_run,
        )

    # Assert
    assert loaded is not None and (loaded.log_level, loaded.dry_run, loaded.health_port) == (
        cli_level,
        cli_dry_run,
        cli_port,
    )


@given(
    env_level=_VALID_LOG_LEVELS,
    env_dry_run=st.booleans(),
    env_port=_VALID_PORTS,
    bad_dotenv_level=_INVALID_LOG_LEVELS,
    bad_dotenv_dry_run=_INVALID_DRY_RUNS,
    bad_dotenv_port=_INVALID_HEALTH_PORTS,
)
@settings(max_examples=40, deadline=None)
def test_valid_process_env_always_beats_invalid_dotenv_without_cli_overrides(
    env_level: LogLevelName,
    env_dry_run: bool,
    env_port: int,
    bad_dotenv_level: str,
    bad_dotenv_dry_run: str,
    bad_dotenv_port: str,
) -> None:
    # Arrange
    dotenv = (
        f"DATABASE_URL={VALID_DATABASE_URL}",
        f"LOG_LEVEL={bad_dotenv_level}",
        f"DRY_RUN={bad_dotenv_dry_run}",
        f"HEALTH_PORT={bad_dotenv_port}",
    )
    env_updates: dict[str, str | None] = {
        "DATABASE_URL": None,
        "LOG_LEVEL": env_level,
        "DRY_RUN": "true" if env_dry_run else "false",
        "HEALTH_PORT": str(env_port),
    }

    # Act
    with _isolated_env_and_cwd(env_updates, dotenv):
        loaded = validate_config()

    # Assert
    assert loaded is not None and (loaded.log_level, loaded.dry_run, loaded.health_port) == (
        env_level,
        env_dry_run,
        env_port,
    )


@given(
    cli_level=_VALID_LOG_LEVELS,
    secret=_SECRET_TOKENS,
)
@settings(max_examples=30, deadline=None)
def test_overriding_one_flag_never_masks_invalid_unrelated_env_or_echoes_secret(
    cli_level: LogLevelName,
    secret: str,
) -> None:
    # Arrange
    env_updates: dict[str, str | None] = {
        "DATABASE_URL": VALID_DATABASE_URL,
        "LOG_LEVEL": "invalid",
        "HEALTH_PORT": secret,
    }
    stdout_buf = io.StringIO()
    stderr_buf = io.StringIO()

    # Act
    with (
        _isolated_env_and_cwd(env_updates),
        contextlib.redirect_stdout(stdout_buf),
        contextlib.redirect_stderr(stderr_buf),
    ):
        loaded = validate_config(log_level=cli_level)

    # Assert
    assert (
        loaded is None
        and stdout_buf.getvalue() == ""
        and secret not in stderr_buf.getvalue()
        and "HEALTH_PORT" in stderr_buf.getvalue()
    )


@given(
    bad_port=_OUT_OF_RANGE_PORTS,
    env_port=_VALID_PORTS,
)
@settings(max_examples=40, deadline=None)
def test_out_of_range_cli_health_port_always_fails_with_preserved_diagnostic(
    bad_port: int,
    env_port: int,
) -> None:
    # Arrange
    env_updates: dict[str, str | None] = {
        "DATABASE_URL": VALID_DATABASE_URL,
        "HEALTH_PORT": str(env_port),
    }
    expected_err = (
        "Configuration validation failed:\n"
        f"  health_port: Port must be between 1 and 65535, got {bad_port}\n"
    )
    stdout_buf = io.StringIO()
    stderr_buf = io.StringIO()

    # Act
    with (
        _isolated_env_and_cwd(env_updates),
        contextlib.redirect_stdout(stdout_buf),
        contextlib.redirect_stderr(stderr_buf),
    ):
        loaded = validate_config(health_port=bad_port)

    # Assert
    assert (loaded, stdout_buf.getvalue(), stderr_buf.getvalue()) == (None, "", expected_err)


@given(
    cli_level=_VALID_LOG_LEVELS,
    cli_dry_run=st.booleans(),
    cli_port=_VALID_PORTS,
    bad_env_level=_INVALID_LOG_LEVELS,
    bad_env_dry_run=_INVALID_DRY_RUNS,
    bad_env_port=_INVALID_HEALTH_PORTS,
)
@settings(max_examples=25, deadline=None)
def test_main_config_check_always_applies_valid_cli_flags_over_invalid_env(
    cli_level: LogLevelName,
    cli_dry_run: bool,
    cli_port: int,
    bad_env_level: str,
    bad_env_dry_run: str,
    bad_env_port: str,
) -> None:
    # Arrange
    env_updates: dict[str, str | None] = {
        "DATABASE_URL": VALID_DATABASE_URL,
        "LOG_LEVEL": bad_env_level,
        "DRY_RUN": bad_env_dry_run,
        "HEALTH_PORT": bad_env_port,
    }
    dry_run_flag = "--dry-run" if cli_dry_run else "--nodry-run"
    argv = [
        "--config-check",
        "--log-level",
        cli_level,
        dry_run_flag,
        "--health-port",
        str(cli_port),
    ]

    # Act
    with _isolated_env_and_cwd(env_updates):
        code, out, err = _invoke_main_silently(argv)

    # Assert
    assert (
        code == EXIT_SUCCESS
        and err == ""
        and f"Log Level: {cli_level}" in out
        and f"Dry Run: {cli_dry_run}" in out
        and f"Health Port: {cli_port}" in out
    )
