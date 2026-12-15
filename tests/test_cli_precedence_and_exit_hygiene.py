"""Unit and subprocess tests for CLI precedence and EPIPE/SIGINT exit hygiene (#287)."""

from __future__ import annotations

import asyncio
import io
import os
import signal
import subprocess
import sys
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import NoReturn

import pytest

import polymarket_insider_tracker.__main__ as cli
from polymarket_insider_tracker.__main__ import (
    EXIT_BROKEN_PIPE,
    EXIT_CONFIG_ERROR,
    EXIT_INTERRUPTED,
    EXIT_SUCCESS,
    main,
    validate_config,
)
from polymarket_insider_tracker.cli_flags import LogLevelName, ParsedCliFlags
from polymarket_insider_tracker.config import Settings

SCRIPT_NAME = "polymarket-insider-tracker"
VALID_DATABASE_URL = "postgresql+psycopg://localhost/test"
SECRET_TOKEN = "PRECSECRET_287_TOKEN"


def _console_script_path() -> Path:
    return Path(sys.executable).parent / SCRIPT_NAME


def _isolated_env(extra: dict[str, str] | None = None) -> dict[str, str]:
    env: dict[str, str] = {"COLUMNS": "80", "PYTHONUTF8": "1"}
    if "PATH" in os.environ:
        env["PATH"] = os.environ["PATH"]
    if extra is not None:
        env.update(extra)
    return env


def _clear_cli_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for key in ("LOG_LEVEL", "DRY_RUN", "HEALTH_PORT"):
        monkeypatch.delenv(key, raising=False)


def _write_dotenv(directory: Path, lines: Sequence[str]) -> None:
    (directory / ".env").write_text("\n".join(lines) + "\n", encoding="utf-8")


def _invoke_main_capturing(
    argv: Sequence[str],
    capsys: pytest.CaptureFixture[str],
) -> tuple[int | str | None, str, str]:
    exit_code: int | str | None = None
    try:
        main(argv)
    except SystemExit as exc:
        exit_code = exc.code
    captured = capsys.readouterr()
    return exit_code, captured.out, captured.err


def _invoke_main_exit_code(argv: Sequence[str]) -> int | str | None:
    try:
        main(argv)
    except SystemExit as exc:
        return exc.code
    return None


def _record_pipeline_runs(monkeypatch: pytest.MonkeyPatch) -> list[tuple[Settings, bool]]:
    runs: list[tuple[Settings, bool]] = []

    async def fake_run_pipeline(settings: Settings, dry_run: bool) -> int:
        runs.append((settings, dry_run))
        return EXIT_SUCCESS

    monkeypatch.setattr(cli, "run_pipeline", fake_run_pipeline)
    return runs


def _run_subprocess_closed_stdout_pipe(
    command: Sequence[str],
    cwd: Path,
    extra_env: dict[str, str] | None = None,
) -> tuple[int, bytes]:
    read_fd, write_fd = os.pipe()
    os.close(read_fd)
    try:
        completed = subprocess.run(
            command,
            cwd=cwd,
            env=_isolated_env(extra_env),
            stdin=subprocess.DEVNULL,
            stdout=write_fd,
            stderr=subprocess.PIPE,
            check=False,
            timeout=30,
        )
    finally:
        os.close(write_fd)
    return completed.returncode, completed.stderr


def _run_subprocess_closed_stdin(
    command: Sequence[str],
    cwd: Path,
    extra_env: dict[str, str] | None = None,
) -> tuple[int, bytes, bytes]:
    read_fd, write_fd = os.pipe()
    os.close(write_fd)
    try:
        completed = subprocess.run(
            command,
            cwd=cwd,
            env=_isolated_env(extra_env),
            stdin=read_fd,
            capture_output=True,
            check=False,
            timeout=30,
        )
    finally:
        os.close(read_fd)
    return completed.returncode, completed.stdout, completed.stderr


def _run_main_with_real_broken_pipe(
    argv: Sequence[str],
    monkeypatch: pytest.MonkeyPatch,
) -> tuple[int | str | None, bool]:
    read_fd, write_fd = os.pipe()
    os.close(read_fd)
    broken_stdout = os.fdopen(write_fd, "w", encoding="utf-8")
    monkeypatch.setattr(sys, "stdout", broken_stdout)
    try:
        code = _invoke_main_exit_code(argv)
        broken_stdout.write("post-redirect-flush-check\n")
        broken_stdout.flush()
        devnull_flush_ok = True
    finally:
        broken_stdout.close()
    return code, devnull_flush_ok


class _BrokenOnWriteStream(io.StringIO):
    """Non-fd stream whose ``write`` raises ``BrokenPipeError``."""

    def write(self, s: str) -> int:
        _ = s
        raise BrokenPipeError(32, "Broken pipe")


class _BrokenOnFlushStream(io.StringIO):
    """Non-fd stream whose ``flush`` raises ``BrokenPipeError``."""

    def flush(self) -> None:
        raise BrokenPipeError(32, "Broken pipe")


class _NoFilenoBrokenStream:
    """Minimal stream without ``fileno`` that raises ``BrokenPipeError`` on write."""

    def write(self, s: str) -> int:
        _ = s
        raise BrokenPipeError(32, "Broken pipe")

    def flush(self) -> None:
        raise BrokenPipeError(32, "Broken pipe")


def _raise_keyboard_interrupt(*_args: object, **_kwargs: object) -> NoReturn:
    raise KeyboardInterrupt


def _raise_sigint(*_args: object, **_kwargs: object) -> NoReturn:
    signal.raise_signal(signal.SIGINT)
    raise RuntimeError("SIGINT did not raise KeyboardInterrupt")


# ---------------------------------------------------------------------------
# 1. Unconditional CLI-over-invalid-env / .env precedence in validate_config
# ---------------------------------------------------------------------------


class TestValidateConfigPrecedence:
    """Valid CLI overrides must beat invalid process-env and .env values."""

    @pytest.mark.parametrize(
        ("invalid_env", "cli_level"),
        [
            ("invalid", "INFO"),
            ("debug", "DEBUG"),
            ("TRACE", "WARNING"),
            ("", "ERROR"),
            ("12345", "CRITICAL"),
        ],
    )
    def test_log_level_cli_override_beats_invalid_process_env(
        self,
        monkeypatch: pytest.MonkeyPatch,
        tmp_path: Path,
        invalid_env: str,
        cli_level: LogLevelName,
    ) -> None:
        # Arrange
        monkeypatch.chdir(tmp_path)
        _clear_cli_env(monkeypatch)
        monkeypatch.setenv("DATABASE_URL", VALID_DATABASE_URL)
        monkeypatch.setenv("LOG_LEVEL", invalid_env)

        # Act
        settings = validate_config(log_level=cli_level)

        # Assert
        assert settings is not None and settings.log_level == cli_level

    @pytest.mark.parametrize(
        ("invalid_env", "cli_dry_run"),
        [
            ("maybe", True),
            ("notabool", False),
            ("true", False),
            ("false", True),
            ("2", False),
        ],
    )
    def test_dry_run_cli_override_beats_invalid_or_opposite_process_env(
        self,
        monkeypatch: pytest.MonkeyPatch,
        tmp_path: Path,
        invalid_env: str,
        cli_dry_run: bool,
    ) -> None:
        # Arrange
        monkeypatch.chdir(tmp_path)
        _clear_cli_env(monkeypatch)
        monkeypatch.setenv("DATABASE_URL", VALID_DATABASE_URL)
        monkeypatch.setenv("DRY_RUN", invalid_env)

        # Act
        settings = validate_config(dry_run=cli_dry_run)

        # Assert
        assert settings is not None and settings.dry_run is cli_dry_run

    @pytest.mark.parametrize(
        ("invalid_env", "cli_port"),
        [
            ("abc", 8080),
            ("99999", 8080),
            ("0", 1),
            ("-1", 65535),
            ("", 9090),
        ],
    )
    def test_health_port_cli_override_beats_invalid_process_env(
        self,
        monkeypatch: pytest.MonkeyPatch,
        tmp_path: Path,
        invalid_env: str,
        cli_port: int,
    ) -> None:
        # Arrange
        monkeypatch.chdir(tmp_path)
        _clear_cli_env(monkeypatch)
        monkeypatch.setenv("DATABASE_URL", VALID_DATABASE_URL)
        monkeypatch.setenv("HEALTH_PORT", invalid_env)

        # Act
        settings = validate_config(health_port=cli_port)

        # Assert
        assert settings is not None and settings.health_port == cli_port

    def test_all_three_cli_overrides_beat_invalid_process_env_and_invalid_dotenv(
        self,
        monkeypatch: pytest.MonkeyPatch,
        tmp_path: Path,
    ) -> None:
        # Arrange
        monkeypatch.chdir(tmp_path)
        _clear_cli_env(monkeypatch)
        _write_dotenv(
            tmp_path,
            [
                f"DATABASE_URL={VALID_DATABASE_URL}",
                "LOG_LEVEL=BAD_DOTENV",
                "DRY_RUN=bad_dotenv",
                "HEALTH_PORT=bad_dotenv",
            ],
        )
        monkeypatch.delenv("DATABASE_URL", raising=False)
        monkeypatch.setenv("LOG_LEVEL", "BAD_ENV")
        monkeypatch.setenv("DRY_RUN", "bad_env")
        monkeypatch.setenv("HEALTH_PORT", "999999")

        # Act
        settings = validate_config(health_port=8081, log_level="WARNING", dry_run=False)

        # Assert
        assert settings is not None and (
            settings.health_port,
            settings.log_level,
            settings.dry_run,
        ) == (8081, "WARNING", False)

    @pytest.mark.parametrize(
        ("dotenv_bad_line", "health_port", "log_level", "dry_run", "expected_tuple"),
        [
            ("LOG_LEVEL=invalid_dotenv", None, "DEBUG", None, ("DEBUG", False, 8080)),
            ("DRY_RUN=maybe_dotenv", None, None, True, ("INFO", True, 8080)),
            ("DRY_RUN=maybe_dotenv", None, None, False, ("INFO", False, 8080)),
            ("HEALTH_PORT=not_a_port", 9090, None, None, ("INFO", False, 9090)),
        ],
    )
    def test_single_cli_override_beats_invalid_dotenv_field(
        self,
        monkeypatch: pytest.MonkeyPatch,
        tmp_path: Path,
        dotenv_bad_line: str,
        health_port: int | None,
        log_level: LogLevelName | None,
        dry_run: bool | None,
        expected_tuple: tuple[str, bool, int],
    ) -> None:
        # Arrange
        monkeypatch.chdir(tmp_path)
        _clear_cli_env(monkeypatch)
        monkeypatch.delenv("DATABASE_URL", raising=False)
        _write_dotenv(tmp_path, [f"DATABASE_URL={VALID_DATABASE_URL}", dotenv_bad_line])

        # Act
        settings = validate_config(
            health_port=health_port,
            log_level=log_level,
            dry_run=dry_run,
        )

        # Assert
        assert (
            settings is not None
            and (settings.log_level, settings.dry_run, settings.health_port) == expected_tuple
        )

    def test_valid_process_env_overrides_invalid_dotenv_without_cli_flags(
        self,
        monkeypatch: pytest.MonkeyPatch,
        tmp_path: Path,
    ) -> None:
        # Arrange
        monkeypatch.chdir(tmp_path)
        _clear_cli_env(monkeypatch)
        _write_dotenv(
            tmp_path,
            [
                f"DATABASE_URL={VALID_DATABASE_URL}",
                "LOG_LEVEL=BAD_DOTENV",
                "DRY_RUN=bad_dotenv",
                "HEALTH_PORT=bad_dotenv",
            ],
        )
        monkeypatch.delenv("DATABASE_URL", raising=False)
        monkeypatch.setenv("LOG_LEVEL", "ERROR")
        monkeypatch.setenv("DRY_RUN", "true")
        monkeypatch.setenv("HEALTH_PORT", "8085")

        # Act
        settings = validate_config()

        # Assert
        assert settings is not None and (
            settings.log_level,
            settings.dry_run,
            settings.health_port,
        ) == ("ERROR", True, 8085)

    @pytest.mark.parametrize("bad_port", [0, -1, 70000, 99999])
    def test_out_of_range_cli_health_port_beats_valid_env_with_preserved_diagnostic(
        self,
        monkeypatch: pytest.MonkeyPatch,
        capsys: pytest.CaptureFixture[str],
        tmp_path: Path,
        bad_port: int,
    ) -> None:
        # Arrange
        monkeypatch.chdir(tmp_path)
        _clear_cli_env(monkeypatch)
        monkeypatch.setenv("DATABASE_URL", VALID_DATABASE_URL)
        monkeypatch.setenv("HEALTH_PORT", "8080")
        expected_err = (
            "Configuration validation failed:\n"
            f"  health_port: Port must be between 1 and 65535, got {bad_port}\n"
        )

        # Act
        settings = validate_config(health_port=bad_port)
        captured = capsys.readouterr()

        # Assert
        assert (settings, captured.out, captured.err) == (None, "", expected_err)

    def test_valid_log_level_override_never_masks_missing_database_url(
        self,
        monkeypatch: pytest.MonkeyPatch,
        capsys: pytest.CaptureFixture[str],
        tmp_path: Path,
    ) -> None:
        # Arrange
        monkeypatch.chdir(tmp_path)
        _clear_cli_env(monkeypatch)
        monkeypatch.delenv("DATABASE_URL", raising=False)
        monkeypatch.setenv("LOG_LEVEL", "invalid")

        # Act
        settings = validate_config(log_level="INFO")
        captured = capsys.readouterr()

        # Assert
        assert (
            settings is None
            and captured.out == ""
            and "Configuration validation failed:" in captured.err
        )

    @pytest.mark.parametrize(
        ("health_port", "log_level", "dry_run", "bad_env_key"),
        [
            (None, "INFO", None, "HEALTH_PORT"),
            (None, "INFO", None, "DRY_RUN"),
            (8080, None, None, "LOG_LEVEL"),
            (8080, None, None, "DRY_RUN"),
            (None, None, True, "LOG_LEVEL"),
            (None, None, False, "HEALTH_PORT"),
        ],
    )
    def test_valid_override_never_masks_unrelated_invalid_env_var(
        self,
        monkeypatch: pytest.MonkeyPatch,
        capsys: pytest.CaptureFixture[str],
        tmp_path: Path,
        health_port: int | None,
        log_level: LogLevelName | None,
        dry_run: bool | None,
        bad_env_key: str,
    ) -> None:
        # Arrange
        monkeypatch.chdir(tmp_path)
        _clear_cli_env(monkeypatch)
        monkeypatch.setenv("DATABASE_URL", VALID_DATABASE_URL)
        monkeypatch.setenv(bad_env_key, SECRET_TOKEN)

        # Act
        settings = validate_config(
            health_port=health_port,
            log_level=log_level,
            dry_run=dry_run,
        )
        captured = capsys.readouterr()

        # Assert
        assert (
            settings is None
            and captured.out == ""
            and bad_env_key in captured.err
            and SECRET_TOKEN not in captured.err
        )


# ---------------------------------------------------------------------------
# 2. End-to-end main() precedence over invalid env and .env
# ---------------------------------------------------------------------------


class TestMainPrecedence:
    """``main(argv)`` must honor valid CLI flags over invalid env and .env."""

    @pytest.mark.parametrize(
        ("bad_env_key", "bad_env_value", "argv", "expected_line"),
        [
            ("LOG_LEVEL", "invalid", ["--config-check", "--log-level", "INFO"], "Log Level: INFO"),
            ("DRY_RUN", "maybe", ["--config-check", "--dry-run"], "Dry Run: True"),
            ("DRY_RUN", "maybe", ["--config-check", "--nodry-run"], "Dry Run: False"),
            ("DRY_RUN", "maybe", ["--config-check", "--dry-run=false"], "Dry Run: False"),
            (
                "HEALTH_PORT",
                "99999",
                ["--config-check", "--health-port", "8080"],
                "Health Port: 8080",
            ),
        ],
    )
    def test_main_config_check_overrides_single_invalid_env_var(
        self,
        monkeypatch: pytest.MonkeyPatch,
        capsys: pytest.CaptureFixture[str],
        tmp_path: Path,
        bad_env_key: str,
        bad_env_value: str,
        argv: list[str],
        expected_line: str,
    ) -> None:
        # Arrange
        monkeypatch.chdir(tmp_path)
        _clear_cli_env(monkeypatch)
        monkeypatch.setenv("DATABASE_URL", VALID_DATABASE_URL)
        monkeypatch.setenv(bad_env_key, bad_env_value)

        # Act
        code, out, err = _invoke_main_capturing(argv, capsys)

        # Assert
        assert code == EXIT_SUCCESS and err == "" and expected_line in out

    def test_main_pipeline_run_overrides_all_invalid_env_and_dotenv_values(
        self,
        monkeypatch: pytest.MonkeyPatch,
        tmp_path: Path,
    ) -> None:
        # Arrange
        monkeypatch.chdir(tmp_path)
        _clear_cli_env(monkeypatch)
        _write_dotenv(
            tmp_path,
            [
                f"DATABASE_URL={VALID_DATABASE_URL}",
                "LOG_LEVEL=bad_dotenv",
                "DRY_RUN=bad_dotenv",
                "HEALTH_PORT=bad_dotenv",
            ],
        )
        monkeypatch.delenv("DATABASE_URL", raising=False)
        monkeypatch.setenv("LOG_LEVEL", "bad_env")
        monkeypatch.setenv("DRY_RUN", "bad_env")
        monkeypatch.setenv("HEALTH_PORT", "bad_env")
        runs = _record_pipeline_runs(monkeypatch)

        # Act
        code = _invoke_main_exit_code(
            ["--log-level", "DEBUG", "--nodry-run", "--health-port", "9091"]
        )

        # Assert
        assert (
            code == EXIT_SUCCESS
            and len(runs) == 1
            and (runs[0][0].log_level, runs[0][0].dry_run, runs[0][0].health_port, runs[0][1])
            == ("DEBUG", False, 9091, False)
        )

    def test_main_nodry_run_overrides_valid_dry_run_true_env(
        self,
        monkeypatch: pytest.MonkeyPatch,
        tmp_path: Path,
    ) -> None:
        # Arrange
        monkeypatch.chdir(tmp_path)
        _clear_cli_env(monkeypatch)
        monkeypatch.setenv("DATABASE_URL", VALID_DATABASE_URL)
        monkeypatch.setenv("DRY_RUN", "true")
        runs = _record_pipeline_runs(monkeypatch)

        # Act
        code = _invoke_main_exit_code(["--nodry-run"])

        # Assert
        assert (
            code == EXIT_SUCCESS
            and len(runs) == 1
            and (runs[0][0].dry_run, runs[0][1]) == (False, False)
        )

    def test_main_out_of_range_health_port_beats_valid_env_with_exit_2(
        self,
        monkeypatch: pytest.MonkeyPatch,
        capsys: pytest.CaptureFixture[str],
        tmp_path: Path,
    ) -> None:
        # Arrange
        monkeypatch.chdir(tmp_path)
        _clear_cli_env(monkeypatch)
        monkeypatch.setenv("DATABASE_URL", VALID_DATABASE_URL)
        monkeypatch.setenv("HEALTH_PORT", "8080")
        expected_err = (
            "Configuration validation failed:\n"
            "  health_port: Port must be between 1 and 65535, got 70000\n"
        )

        # Act
        code, out, err = _invoke_main_capturing(["--health-port", "70000"], capsys)

        # Assert
        assert (code, out, err) == (EXIT_CONFIG_ERROR, "", expected_err)


# ---------------------------------------------------------------------------
# 3. BrokenPipeError (EPIPE -> exit 141, 0 bytes on stderr)
# ---------------------------------------------------------------------------


class TestBrokenPipeSubprocessHygiene:
    """Real subprocesses with a closed stdout pipe must exit 141 with 0 stderr bytes."""

    @pytest.mark.parametrize(
        ("argv", "extra_env"),
        [
            (["--help"], None),
            (["-h"], None),
            (["--version"], None),
            (["--config-check"], {"DATABASE_URL": VALID_DATABASE_URL}),
            (["--help"], {"PYTHONUNBUFFERED": "1"}),
            (["--version"], {"PYTHONUNBUFFERED": "1"}),
            (
                ["--config-check"],
                {"DATABASE_URL": VALID_DATABASE_URL, "PYTHONUNBUFFERED": "1"},
            ),
        ],
    )
    def test_module_cli_closed_stdout_pipe_exits_141_silently(
        self,
        tmp_path: Path,
        argv: list[str],
        extra_env: dict[str, str] | None,
    ) -> None:
        # Arrange
        command = [sys.executable, "-m", "polymarket_insider_tracker", *argv]

        # Act
        result = _run_subprocess_closed_stdout_pipe(command, tmp_path, extra_env)

        # Assert
        assert result == (EXIT_BROKEN_PIPE, b"")

    @pytest.mark.parametrize(
        ("argv", "extra_env"),
        [
            (["--help"], None),
            (["-h"], None),
            (["--version"], None),
            (["--config-check"], {"DATABASE_URL": VALID_DATABASE_URL}),
        ],
    )
    def test_console_script_closed_stdout_pipe_exits_141_silently(
        self,
        tmp_path: Path,
        argv: list[str],
        extra_env: dict[str, str] | None,
    ) -> None:
        # Arrange
        command = [str(_console_script_path()), *argv]

        # Act
        result = _run_subprocess_closed_stdout_pipe(command, tmp_path, extra_env)

        # Assert
        assert result == (EXIT_BROKEN_PIPE, b"")


class TestBrokenPipeInProcessHygiene:
    """In-process BrokenPipeError tests covering OS-fd redirect and non-fd fallback."""

    @pytest.mark.parametrize(
        "argv",
        [
            ["--help"],
            ["--version"],
            ["--config-check"],
        ],
    )
    def test_real_closed_pipe_fd_redirects_to_devnull_and_exits_141(
        self,
        monkeypatch: pytest.MonkeyPatch,
        tmp_path: Path,
        argv: list[str],
    ) -> None:
        # Arrange
        monkeypatch.chdir(tmp_path)
        _clear_cli_env(monkeypatch)
        monkeypatch.setenv("DATABASE_URL", VALID_DATABASE_URL)

        # Act
        result = _run_main_with_real_broken_pipe(argv, monkeypatch)

        # Assert
        assert result == (EXIT_BROKEN_PIPE, True)

    @pytest.mark.parametrize(
        ("argv", "stream_factory"),
        [
            (["--help"], _BrokenOnWriteStream),
            (["--help"], _BrokenOnFlushStream),
            (["--help"], _NoFilenoBrokenStream),
            (["--version"], _BrokenOnWriteStream),
            (["--version"], _BrokenOnFlushStream),
            (["--config-check"], _BrokenOnWriteStream),
            (["--config-check"], _BrokenOnFlushStream),
        ],
    )
    def test_non_fd_stream_broken_pipe_exits_141_with_empty_stderr(
        self,
        monkeypatch: pytest.MonkeyPatch,
        tmp_path: Path,
        argv: list[str],
        stream_factory: Callable[[], object],
    ) -> None:
        # Arrange
        monkeypatch.chdir(tmp_path)
        _clear_cli_env(monkeypatch)
        monkeypatch.setenv("DATABASE_URL", VALID_DATABASE_URL)
        stderr_buf = io.StringIO()
        monkeypatch.setattr(sys, "stdout", stream_factory())
        monkeypatch.setattr(sys, "stderr", stderr_buf)

        # Act
        code = _invoke_main_exit_code(argv)

        # Assert
        assert (code, stderr_buf.getvalue()) == (EXIT_BROKEN_PIPE, "")


# ---------------------------------------------------------------------------
# 4. Pre-loop KeyboardInterrupt (SIGINT -> exit 130, 0 bytes on stderr)
# ---------------------------------------------------------------------------


class TestPreLoopKeyboardInterrupt:
    """Pre-loop KeyboardInterrupt at any stage must exit 130 cleanly without traceback."""

    @pytest.mark.parametrize(
        ("patch_attr", "argv"),
        [
            ("parse_cli_flags", ["--config-check"]),
            ("validate_config", ["--config-check"]),
            ("apply_cli_overrides", ["--config-check"]),
            ("configure_logging", ["--config-check"]),
            ("print_banner", ["--config-check"]),
            ("print_banner", []),
            ("run_config_check", ["--config-check"]),
            ("print_config_summary", []),
        ],
    )
    def test_main_catches_pre_loop_keyboard_interrupt_and_exits_130_silently(
        self,
        monkeypatch: pytest.MonkeyPatch,
        capsys: pytest.CaptureFixture[str],
        tmp_path: Path,
        patch_attr: str,
        argv: list[str],
    ) -> None:
        # Arrange
        monkeypatch.chdir(tmp_path)
        _clear_cli_env(monkeypatch)
        monkeypatch.setenv("DATABASE_URL", VALID_DATABASE_URL)
        monkeypatch.setattr(cli, patch_attr, _raise_keyboard_interrupt)

        # Act
        code, _out, err = _invoke_main_capturing(argv, capsys)

        # Assert
        assert (code, err) == (EXIT_INTERRUPTED, "")

    def test_main_catches_pre_loop_keyboard_interrupt_before_logging_with_zero_stdout(
        self,
        monkeypatch: pytest.MonkeyPatch,
        capsys: pytest.CaptureFixture[str],
        tmp_path: Path,
    ) -> None:
        # Arrange
        monkeypatch.chdir(tmp_path)
        _clear_cli_env(monkeypatch)
        monkeypatch.setenv("DATABASE_URL", VALID_DATABASE_URL)
        monkeypatch.setattr(cli, "validate_config", _raise_keyboard_interrupt)

        # Act
        result = _invoke_main_capturing(["--config-check"], capsys)

        # Assert
        assert result == (EXIT_INTERRUPTED, "", "")

    def test_main_catches_real_sigint_before_loop_and_exits_130_silently(
        self,
        monkeypatch: pytest.MonkeyPatch,
        capsys: pytest.CaptureFixture[str],
        tmp_path: Path,
    ) -> None:
        # Arrange
        monkeypatch.chdir(tmp_path)
        _clear_cli_env(monkeypatch)
        monkeypatch.setenv("DATABASE_URL", VALID_DATABASE_URL)
        monkeypatch.setattr(cli, "validate_config", _raise_sigint)

        # Act
        result = _invoke_main_capturing(["--config-check"], capsys)

        # Assert
        assert result == (EXIT_INTERRUPTED, "", "")

    def test_main_catches_keyboard_interrupt_during_asyncio_run_entry(
        self,
        monkeypatch: pytest.MonkeyPatch,
        capsys: pytest.CaptureFixture[str],
        tmp_path: Path,
    ) -> None:
        # Arrange
        monkeypatch.chdir(tmp_path)
        _clear_cli_env(monkeypatch)
        monkeypatch.setenv("DATABASE_URL", VALID_DATABASE_URL)

        def fake_asyncio_run(coro: object) -> NoReturn:
            close = getattr(coro, "close", None)
            if callable(close):
                close()
            raise KeyboardInterrupt

        monkeypatch.setattr(asyncio, "run", fake_asyncio_run)

        # Act
        code, _out, err = _invoke_main_capturing(["--dry-run"], capsys)

        # Assert
        assert (code, err) == (EXIT_INTERRUPTED, "")

    def test_subprocess_pre_loop_sigint_exits_130_with_zero_stderr(self, tmp_path: Path) -> None:
        # Arrange
        snippet = (
            "import signal\n"
            "import polymarket_insider_tracker.__main__ as cli\n"
            "def _interrupt(_argv):\n"
            "    signal.raise_signal(signal.SIGINT)\n"
            "cli.parse_cli_flags = _interrupt\n"
            "cli.main(['--config-check'])\n"
        )

        # Act
        completed = subprocess.run(
            [sys.executable, "-c", snippet],
            cwd=tmp_path,
            env=_isolated_env({"DATABASE_URL": VALID_DATABASE_URL}),
            stdin=subprocess.DEVNULL,
            capture_output=True,
            check=False,
            timeout=30,
        )

        # Assert
        assert (completed.returncode, completed.stdout, completed.stderr) == (
            EXIT_INTERRUPTED,
            b"",
            b"",
        )


# ---------------------------------------------------------------------------
# 5. Non-interactive / closed-stdin subprocess behavior (contract §7 item 1)
# ---------------------------------------------------------------------------


class TestClosedStdinNonInteractive:
    """CLI commands must succeed without reading stdin when stdin is closed/EOF."""

    @pytest.mark.parametrize(
        ("argv", "extra_env"),
        [
            (["--help"], None),
            (["--version"], None),
            (["--config-check"], {"DATABASE_URL": VALID_DATABASE_URL}),
        ],
    )
    def test_cli_succeeds_with_closed_stdin_pipe(
        self,
        tmp_path: Path,
        argv: list[str],
        extra_env: dict[str, str] | None,
    ) -> None:
        # Arrange
        command = [sys.executable, "-m", "polymarket_insider_tracker", *argv]

        # Act
        code, stdout, stderr = _run_subprocess_closed_stdin(command, tmp_path, extra_env)

        # Assert
        assert code == EXIT_SUCCESS and len(stdout) > 0 and stderr == b""


# ---------------------------------------------------------------------------
# 6. Exact EXIT_BROKEN_PIPE constant value & signature compatibility
# ---------------------------------------------------------------------------


class TestExitConstantAndApi:
    """Verify additive constant and ParsedCliFlags integration."""

    def test_exit_broken_pipe_equals_128_plus_sigpipe(self) -> None:
        # Arrange
        expected = 128 + signal.SIGPIPE.value

        # Act
        actual = EXIT_BROKEN_PIPE

        # Assert
        assert actual == expected

    def test_validate_config_preserves_monkeypatched_get_settings_when_no_overrides(
        self,
        monkeypatch: pytest.MonkeyPatch,
        tmp_path: Path,
    ) -> None:
        # Arrange
        monkeypatch.chdir(tmp_path)
        _clear_cli_env(monkeypatch)
        monkeypatch.setenv("DATABASE_URL", VALID_DATABASE_URL)
        sentinel = Settings()
        calls: list[str] = []

        def fake_get_settings() -> Settings:
            calls.append("called")
            return sentinel

        monkeypatch.setattr(cli, "get_settings", fake_get_settings)

        # Act
        result = validate_config()

        # Assert
        assert (result is sentinel, calls) == (True, ["called"])

    def test_apply_cli_overrides_remains_idempotent_after_validate_config(
        self,
        monkeypatch: pytest.MonkeyPatch,
        tmp_path: Path,
    ) -> None:
        # Arrange
        monkeypatch.chdir(tmp_path)
        _clear_cli_env(monkeypatch)
        monkeypatch.setenv("DATABASE_URL", VALID_DATABASE_URL)
        monkeypatch.setenv("LOG_LEVEL", "invalid")
        monkeypatch.setenv("DRY_RUN", "invalid")
        monkeypatch.setenv("HEALTH_PORT", "invalid")
        parsed = ParsedCliFlags(log_level="ERROR", dry_run=False, health_port=9191)

        # Act
        loaded = validate_config(
            health_port=parsed.health_port,
            log_level=parsed.log_level,
            dry_run=parsed.dry_run,
        )
        if loaded is not None:
            cli.apply_cli_overrides(loaded, parsed)

        # Assert
        assert loaded is not None and (loaded.log_level, loaded.dry_run, loaded.health_port) == (
            "ERROR",
            False,
            9191,
        )
