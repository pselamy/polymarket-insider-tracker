"""Tests for the CLI entry point."""

from __future__ import annotations

import asyncio

import pytest

import polymarket_insider_tracker.__main__ as cli
from polymarket_insider_tracker.__main__ import (
    EXIT_CONFIG_ERROR,
    EXIT_ERROR,
    EXIT_SUCCESS,
    configure_logging,
    main,
    print_banner,
    run_config_check,
    validate_config,
)
from polymarket_insider_tracker.cli_flags import ParsedCliFlags, parse_cli_flags
from polymarket_insider_tracker.config import (
    Settings,
    WebSocketSettingDeprecationWarning,
    websocket_deprecation_message,
)
from polymarket_insider_tracker.pipeline import Pipeline
from tests.fakes import resist_cancellation_for


def _record_pipeline_runs(monkeypatch: pytest.MonkeyPatch) -> list[tuple[Settings, bool]]:
    """Replace ``cli.run_pipeline`` with a successful stub; return its (settings, dry_run) calls."""
    runs: list[tuple[Settings, bool]] = []

    async def run_pipeline(settings: Settings, dry_run: bool) -> int:
        runs.append((settings, dry_run))
        return EXIT_SUCCESS

    monkeypatch.setattr(cli, "run_pipeline", run_pipeline)
    return runs


class TestParseCliFlags:
    """Tests for CLI flag parsing via ``cli_flags.parse_cli_flags``."""

    def test_parser_has_version(self) -> None:
        """Parser should recognize --version flag."""
        # Arrange
        argv = ["--version"]

        # Act
        parsed = parse_cli_flags(argv)

        # Assert
        assert parsed.version is True

    def test_parser_config_check(self) -> None:
        """Parser should accept --config-check flag."""
        # Arrange
        argv = ["--config-check"]

        # Act
        parsed = parse_cli_flags(argv)

        # Assert
        assert parsed.config_check is True

    def test_parser_log_level(self) -> None:
        """Parser should accept --log-level option."""
        # Arrange
        argv = ["--log-level", "DEBUG"]

        # Act
        parsed = parse_cli_flags(argv)

        # Assert
        assert parsed.log_level == "DEBUG"

    def test_parser_dry_run(self) -> None:
        """Parser should accept --dry-run flag."""
        # Arrange
        argv = ["--dry-run"]

        # Act
        parsed = parse_cli_flags(argv)

        # Assert
        assert parsed.dry_run is True

    def test_parser_health_port(self) -> None:
        """Parser should accept --health-port option."""
        # Arrange
        argv = ["--health-port", "9090"]

        # Act
        parsed = parse_cli_flags(argv)

        # Assert
        assert parsed.health_port == 9090

    def test_parser_default_values(self) -> None:
        """Parser should have correct defaults."""
        # Arrange
        expected = ParsedCliFlags(
            help=False,
            version=False,
            config_check=False,
            log_level=None,
            dry_run=None,
            health_port=None,
        )

        # Act
        parsed = parse_cli_flags([])

        # Assert
        assert parsed == expected


class TestConfigureLogging:
    """Tests for logging configuration."""

    def test_configure_logging_info(self) -> None:
        """Should configure logging at INFO level."""
        configure_logging("INFO")
        import logging

        assert logging.getLogger().level == logging.INFO

    def test_configure_logging_debug(self) -> None:
        """Should configure logging at DEBUG level."""
        configure_logging("DEBUG")
        import logging

        assert logging.getLogger().level == logging.DEBUG


class TestPrintBanner:
    """Tests for banner printing."""

    def test_banner_contains_app_name(self, capsys: pytest.CaptureFixture[str]) -> None:
        """Banner should contain application name."""
        print_banner()
        captured = capsys.readouterr()
        assert "Polymarket Insider Tracker" in captured.out

    def test_banner_contains_version(self, capsys: pytest.CaptureFixture[str]) -> None:
        """Banner should contain version."""
        print_banner()
        captured = capsys.readouterr()
        assert "v0.1.0" in captured.out


class TestValidateConfig:
    """Tests for configuration validation."""

    def test_validate_config_success(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Should return settings on valid config."""
        monkeypatch.setenv("DATABASE_URL", "postgresql://localhost/test")

        settings = validate_config()
        assert settings is not None

    def test_validate_config_failure(
        self, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        """Should return None on invalid config."""
        # Clear any existing DATABASE_URL
        monkeypatch.delenv("DATABASE_URL", raising=False)

        settings = validate_config()
        assert settings is None

        captured = capsys.readouterr()
        assert "Configuration validation failed" in captured.err

    def test_validation_stderr_never_echoes_a_credential_bearing_url(
        self, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        """A malformed URL that carries a secret must be rejected without echoing it."""
        monkeypatch.setenv("DATABASE_URL", "postgresql://localhost/test")
        monkeypatch.setenv("POLYGON_RPC_URL", "https://https://user:TOPSECRET@example.com/hook")

        settings = validate_config()
        assert settings is None

        captured = capsys.readouterr()
        assert "Configuration validation failed" in captured.err
        assert "TOPSECRET" not in captured.err
        assert "TOPSECRET" not in captured.out

    @pytest.mark.parametrize(
        "env_name",
        ["POLYGON_RPC_URL", "POLYMARKET_TRADES_URL", "REDIS_URL"],
    )
    def test_nfkc_poisoned_url_never_echoes_a_credential(
        self, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], env_name: str
    ) -> None:
        """Round-14 High: an NFKC-rejected URL with a secret is mapped to a fixed message."""
        secret = "CONFIGNFKCSECRET_R16"
        monkeypatch.setenv("DATABASE_URL", "postgresql://localhost/test")
        monkeypatch.setenv("POLYMARKET_TRADES_URL", "https://trades.invalid/trades")
        monkeypatch.setenv("POLYGON_RPC_URL", "https://polygon-rpc.com")
        monkeypatch.setenv("REDIS_URL", "redis://localhost:6379")
        if env_name == "REDIS_URL":
            poisoned = f"redis://user:{secret}@host\uff0foops/0"
        else:
            poisoned = f"https://user:{secret}@host\uff0foops/path"
        monkeypatch.setenv(env_name, poisoned)

        settings = validate_config()
        assert settings is None

        captured = capsys.readouterr()
        assert "Configuration validation failed" in captured.err
        assert secret not in captured.err
        assert secret not in captured.out
        assert (
            "invalid host component: contains characters rejected by URL normalization"
            in captured.err
        )

    @pytest.mark.parametrize(
        ("env_name", "poisoned"),
        [
            ("REDIS_URL", "redis://user:pw@host:PORTMSGSECRET_R18/0"),
            ("REDIS_URL", "redis://[::1]:PORTMSGSECRET_R18/0"),
            ("POLYMARKET_TRADES_URL", "https://user@[::1]:PORTMSGSECRET_R18/v2/x"),
        ],
    )
    def test_port_shaped_credential_maps_to_the_port_failure_class(
        self,
        monkeypatch: pytest.MonkeyPatch,
        capsys: pytest.CaptureFixture[str],
        env_name: str,
        poisoned: str,
    ) -> None:
        """Round-18: the CLI diagnostic names the real failure class, value-free.

        The field name inside ``REDIS_URL has an invalid port`` used to match
        the ``redis`` scheme marker, printing ``must start with redis://`` for
        a URL that does start with ``redis://`` and hiding the actual defect.
        """
        monkeypatch.setenv("DATABASE_URL", "postgresql://localhost/test")
        monkeypatch.setenv("POLYMARKET_TRADES_URL", "https://trades.invalid/trades")
        monkeypatch.setenv("POLYGON_RPC_URL", "https://polygon-rpc.com")
        monkeypatch.setenv("REDIS_URL", "redis://localhost:6379")
        monkeypatch.setenv(env_name, poisoned)

        settings = validate_config()
        assert settings is None

        captured = capsys.readouterr()
        assert "PORTMSGSECRET_R18" not in captured.err + captured.out
        assert "has an invalid port" in captured.err


class TestRunConfigCheck:
    """Tests for config check mode."""

    def test_config_check_prints_summary(
        self, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        """Config check should print configuration summary."""
        monkeypatch.setenv("DATABASE_URL", "postgresql://localhost/test")

        settings = validate_config()
        assert settings is not None

        result = run_config_check(settings)
        assert result == EXIT_SUCCESS

        captured = capsys.readouterr()
        assert "Configuration is valid!" in captured.out
        assert "Configuration:" in captured.out

    def test_config_check_prints_the_trades_source_and_legacy_disposition(
        self, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        """The check names the supported source settings and reports no WebSocket host."""
        monkeypatch.setenv("DATABASE_URL", "postgresql://localhost/test")
        monkeypatch.delenv("POLYMARKET_WS_URL", raising=False)
        settings = validate_config()
        assert settings is not None

        run_config_check(settings)

        out = capsys.readouterr().out
        assert "Trades URL: https://data-api.polymarket.com/***path***" in out
        assert "Trades Coverage: all" in out
        assert "Trades Poll Interval: 5s" in out
        assert "Trades Recovery Horizon: 600s" in out
        assert "WebSocket URL: (not set)" in out
        assert "deprecated" not in out.lower()

    def test_config_check_repeats_the_deprecation_warning_when_legacy_url_is_set(
        self, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        """A set POLYMARKET_WS_URL is reported as deprecated with the replacement variables."""
        monkeypatch.setenv("DATABASE_URL", "postgresql://localhost/test")
        monkeypatch.setenv("POLYMARKET_WS_URL", "wss://legacy.invalid/ws")
        with pytest.warns(WebSocketSettingDeprecationWarning):
            settings = validate_config()
        assert settings is not None

        run_config_check(settings)

        out = capsys.readouterr().out
        assert "WebSocket URL: (deprecated, set)" in out
        assert websocket_deprecation_message() in out
        assert "legacy.invalid" not in out

    def test_config_check_never_prints_trades_url_credentials(
        self, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        """Round-4 finding 6: the CLI printed the raw trades URL, leaking userinfo
        and query-string credentials to stdout."""
        user_secret = "cli-trades-userinfo-secret"
        query_secret = "cli-trades-query-secret"
        monkeypatch.setenv("DATABASE_URL", "postgresql://localhost/test")
        monkeypatch.setenv(
            "POLYMARKET_TRADES_URL",
            f"https://user:{user_secret}@data.example.com?apikey={query_secret}",
        )
        settings = validate_config()
        assert settings is not None

        run_config_check(settings)

        out = capsys.readouterr().out
        assert user_secret not in out
        assert query_secret not in out
        assert "data.example.com" in out

    def test_config_check_states_offline_syntax_only(
        self, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        """Config check must explicitly state it is an offline syntax check and not claim ready to run."""
        monkeypatch.setenv("DATABASE_URL", "postgresql://localhost/test")
        settings = validate_config()
        assert settings is not None

        result = run_config_check(settings)
        assert result == EXIT_SUCCESS

        out = capsys.readouterr().out
        assert "Offline syntax and structure checks passed." in out
        assert (
            "Note: --config-check validates syntax and configuration only; runtime readiness" in out
        )
        assert "All checks passed. Ready to run." not in out


class TestMain:
    """Tests for main entry point."""

    def test_main_with_health_port_override(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Main should pass overridden health port to settings and run_pipeline."""
        monkeypatch.setenv("DATABASE_URL", "postgresql://localhost/test")
        runs = _record_pipeline_runs(monkeypatch)

        with pytest.raises(SystemExit) as exc_info:
            main(["--health-port", "9090", "--dry-run"])

        assert exc_info.value.code == EXIT_SUCCESS
        assert len(runs) == 1
        settings, dry_run = runs[0]
        assert settings.health_port == 9090
        assert dry_run is True

    def test_main_with_invalid_health_port(
        self, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        """Main should reject out-of-range health port and exit with config error."""
        monkeypatch.setenv("DATABASE_URL", "postgresql://localhost/test")

        with pytest.raises(SystemExit) as exc_info:
            main(["--health-port", "99999"])

        assert exc_info.value.code == EXIT_CONFIG_ERROR
        err = capsys.readouterr().err
        assert "health_port" in err

    def test_main_with_config_check(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Main should exit successfully with --config-check."""
        monkeypatch.setenv("DATABASE_URL", "postgresql://localhost/test")

        with pytest.raises(SystemExit) as exc_info:
            main(["--config-check"])

        assert exc_info.value.code == EXIT_SUCCESS

    def test_main_with_invalid_config(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Main should exit with config error on invalid config."""
        monkeypatch.delenv("DATABASE_URL", raising=False)

        with pytest.raises(SystemExit) as exc_info:
            main([])

        assert exc_info.value.code == EXIT_CONFIG_ERROR

    def test_main_with_dry_run_and_config_check(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Main should handle dry-run with config-check."""
        monkeypatch.setenv("DATABASE_URL", "postgresql://localhost/test")

        with pytest.raises(SystemExit) as exc_info:
            main(["--config-check", "--dry-run"])

        assert exc_info.value.code == EXIT_SUCCESS

    def test_main_runs_pipeline(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Main should run the pipeline with the validated settings and dry-run flag."""
        monkeypatch.setenv("DATABASE_URL", "postgresql://localhost/test")
        runs = _record_pipeline_runs(monkeypatch)

        with pytest.raises(SystemExit) as exc_info:
            main(["--dry-run"])

        assert exc_info.value.code == EXIT_SUCCESS
        assert [(settings.database.url, dry_run) for settings, dry_run in runs] == [
            ("postgresql+psycopg://localhost/test", True)
        ]

    def test_main_exits_with_error_when_pipeline_encounters_worker_error(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Main should exit with EXIT_ERROR (code 1) when run_pipeline reports worker error."""
        monkeypatch.setenv("DATABASE_URL", "postgresql://localhost/test")

        async def run_pipeline(_settings: Settings, _dry_run: bool) -> int:
            return EXIT_ERROR

        monkeypatch.setattr(cli, "run_pipeline", run_pipeline)

        with pytest.raises(SystemExit) as exc_info:
            main([])

        assert exc_info.value.code == EXIT_ERROR


class HangingStopPipeline(Pipeline):
    """Working fake whose graceful stop never finishes on its own."""

    def __init__(self, settings: Settings, *, dry_run: bool = False) -> None:
        super().__init__(settings, dry_run=dry_run)
        self._stop_event = asyncio.Event()
        self.stop_calls = 0

    async def start(self) -> None:
        # Simulate an immediate internal stop request so run_pipeline reaches stop().
        assert self._stop_event is not None
        self._stop_event.set()

    async def stop(self) -> None:
        self.stop_calls += 1
        await asyncio.sleep(3600)


class CountingStopPipeline(HangingStopPipeline):
    """Working fake whose stop succeeds instantly, for counting stop attempts."""

    async def stop(self) -> None:
        self.stop_calls += 1


class CancellationResistantStopPipeline(HangingStopPipeline):
    """Working fake whose stop suppresses cancellation and finishes late on its own."""

    def __init__(self, settings: Settings, *, dry_run: bool = False) -> None:
        super().__init__(settings, dry_run=dry_run)
        self.stop_finished = asyncio.Event()

    async def stop(self) -> None:
        self.stop_calls += 1
        await resist_cancellation_for(0.5)
        self.stop_finished.set()


class TestRunPipelineExitCode:
    """Only a terminal pipeline failure is a failing exit code."""

    @pytest.mark.parametrize(
        ("terminal", "errors", "expected"), [(True, 0, EXIT_ERROR), (False, 3, EXIT_SUCCESS)]
    )
    async def test_exit_code_follows_the_terminal_state(
        self, monkeypatch: pytest.MonkeyPatch, terminal: bool, errors: int, expected: int
    ) -> None:
        monkeypatch.setenv("DATABASE_URL", "postgresql://localhost/test")
        settings = validate_config()
        assert settings is not None

        def factory(settings: Settings, *, dry_run: bool = False) -> CountingStopPipeline:
            pipeline = CountingStopPipeline(settings, dry_run=dry_run)
            pipeline.stats.errors = errors
            if terminal:
                pipeline.enter_terminal_state()
            return pipeline

        run = cli.run_pipeline(settings, True, 1.0, pipeline_factory=factory)

        assert await asyncio.wait_for(run, timeout=5.0) == expected


class TestRunPipelineShutdownTimeout:
    """run_pipeline must enforce shutdown_timeout around pipeline.stop (US3 scenario 4)."""

    async def test_hanging_pipeline_stop_is_bounded_and_exits_error(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A hung stop is one attempt under one deadline: exit 1 in ~timeout, not 2x."""
        monkeypatch.setenv("DATABASE_URL", "postgresql://localhost/test")
        settings = validate_config()
        assert settings is not None

        from polymarket_insider_tracker.__main__ import run_pipeline

        created: list[HangingStopPipeline] = []

        def factory(settings: Settings, *, dry_run: bool = False) -> HangingStopPipeline:
            created.append(HangingStopPipeline(settings, dry_run=dry_run))
            return created[-1]

        start = asyncio.get_running_loop().time()
        exit_code = await asyncio.wait_for(
            run_pipeline(
                settings,
                dry_run=True,
                shutdown_timeout=0.2,
                pipeline_factory=factory,
            ),
            timeout=5.0,
        )
        elapsed = asyncio.get_running_loop().time() - start

        assert exit_code == EXIT_ERROR
        assert created[0].stop_calls == 1
        # One 0.2s deadline, not the doubled 0.4s the cleanup callback used to add.
        assert elapsed < 0.35

    async def test_successful_stop_is_not_repeated_by_cleanup(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """After the explicit stop finishes, shutdown cleanup must not stop again."""
        monkeypatch.setenv("DATABASE_URL", "postgresql://localhost/test")
        settings = validate_config()
        assert settings is not None

        from polymarket_insider_tracker.__main__ import EXIT_SUCCESS, run_pipeline

        created: list[CountingStopPipeline] = []

        def factory(settings: Settings, *, dry_run: bool = False) -> CountingStopPipeline:
            created.append(CountingStopPipeline(settings, dry_run=dry_run))
            return created[-1]

        exit_code = await asyncio.wait_for(
            run_pipeline(
                settings,
                dry_run=True,
                shutdown_timeout=1.0,
                pipeline_factory=factory,
            ),
            timeout=5.0,
        )

        assert exit_code == EXIT_SUCCESS
        assert created[0].stop_calls == 1

    async def test_cancellation_resistant_stop_cannot_defeat_the_deadline(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Round-4 finding 7: a stop that suppresses cancellation used to make a tiny
        timeout return success only after the stop's own 0.5s. The deadline must be
        enforced independently of coroutine cooperation, and the late completion must
        still be reported as a timeout (exit 1), never as success."""
        monkeypatch.setenv("DATABASE_URL", "postgresql://localhost/test")
        settings = validate_config()
        assert settings is not None

        from polymarket_insider_tracker.__main__ import run_pipeline

        created: list[CancellationResistantStopPipeline] = []

        def factory(settings: Settings, *, dry_run: bool = False) -> HangingStopPipeline:
            created.append(CancellationResistantStopPipeline(settings, dry_run=dry_run))
            return created[-1]

        start = asyncio.get_running_loop().time()
        exit_code = await asyncio.wait_for(
            run_pipeline(
                settings,
                dry_run=True,
                shutdown_timeout=0.05,
                pipeline_factory=factory,
            ),
            timeout=5.0,
        )
        elapsed = asyncio.get_running_loop().time() - start

        assert exit_code == EXIT_ERROR
        assert created[0].stop_calls == 1
        assert elapsed < 0.4, f"run_pipeline took {elapsed:.3f}s despite the 0.05s deadline"
        # The abandoned stop finishes in the background; wait so it cannot leak.
        await asyncio.wait_for(created[0].stop_finished.wait(), timeout=2.0)


class TestCliOverrideConsistency:
    """Round-4 finding 8: every CLI override must appear identically in runtime
    configuration and in every printed summary (FR-004)."""

    def test_config_check_reflects_dry_run_and_log_level_overrides(
        self, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        monkeypatch.setenv("DATABASE_URL", "postgresql://localhost/test")

        with pytest.raises(SystemExit) as exc_info:
            main(["--config-check", "--dry-run", "--log-level", "DEBUG"])

        assert exc_info.value.code == EXIT_SUCCESS
        out = capsys.readouterr().out
        assert "Dry Run: True" in out
        assert "Log Level: DEBUG" in out
        assert "Dry Run: False" not in out
        assert "Log Level: INFO" not in out

    def test_overrides_reach_runtime_settings_and_summary_alike(
        self, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        monkeypatch.setenv("DATABASE_URL", "postgresql://localhost/test")
        runs = _record_pipeline_runs(monkeypatch)

        with pytest.raises(SystemExit):
            main(["--dry-run", "--log-level", "WARNING"])

        settings, dry_run = runs[0]
        assert dry_run is True
        assert settings.dry_run is True
        assert settings.log_level == "WARNING"
        assert settings.redacted_summary()["dry_run"] == "True"
        out = capsys.readouterr().out
        assert "Dry Run: True" in out
        assert "Log Level: WARNING" in out

    def test_environment_values_survive_without_cli_overrides(
        self, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        monkeypatch.setenv("DATABASE_URL", "postgresql://localhost/test")
        monkeypatch.setenv("DRY_RUN", "true")
        monkeypatch.setenv("LOG_LEVEL", "ERROR")

        with pytest.raises(SystemExit) as exc_info:
            main(["--config-check"])

        assert exc_info.value.code == EXIT_SUCCESS
        out = capsys.readouterr().out
        assert "Dry Run: True" in out
        assert "Log Level: ERROR" in out


class TestIntegration:
    """Integration tests for CLI invocation."""

    def test_cli_help_option(self, capsys: pytest.CaptureFixture[str]) -> None:
        """CLI should display help with -h option."""
        with pytest.raises(SystemExit) as exc_info:
            main(["-h"])

        assert exc_info.value.code == 0
        captured = capsys.readouterr()
        assert "polymarket-insider-tracker" in captured.out
        assert "--config-check" in captured.out
        assert "--dry-run" in captured.out
        assert "--log-level" in captured.out

    def test_cli_version_option(self, capsys: pytest.CaptureFixture[str]) -> None:
        """CLI should display version with --version option."""
        with pytest.raises(SystemExit) as exc_info:
            main(["--version"])

        assert exc_info.value.code == 0
        captured = capsys.readouterr()
        assert "0.1.0" in captured.out

    def test_cli_invalid_log_level(self, capsys: pytest.CaptureFixture[str]) -> None:
        """CLI should reject invalid log level with value-free Class 5 stderr."""
        with pytest.raises(SystemExit) as exc_info:
            main(["--log-level", "INVALID"])

        assert exc_info.value.code == EXIT_CONFIG_ERROR
        captured = capsys.readouterr()
        assert captured.out == ""
        assert captured.err == (
            "polymarket-insider-tracker: error: flag --log-level: value must be one of "
            "DEBUG, INFO, WARNING, ERROR, CRITICAL (case-sensitive)\n"
            "Run 'polymarket-insider-tracker --help' for usage.\n"
        )
