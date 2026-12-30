"""Tests for configuration management service."""

from __future__ import annotations

import contextlib
import os
import warnings
from collections.abc import Generator, Iterator, Mapping
from pathlib import Path
from typing import TYPE_CHECKING, TypeVar

import pytest
from pydantic import ValidationError

from polymarket_insider_tracker.config import (
    DatabaseSettings,
    DetectorSettings,
    DiscordSettings,
    PolygonSettings,
    PolymarketSettings,
    RedisSettings,
    Settings,
    TelegramSettings,
    TradesCoverage,
    WebSocketSettingDeprecationWarning,
    clear_settings_cache,
    get_settings,
    websocket_deprecation_message,
)
from polymarket_insider_tracker.storage.database_url import DatabaseUrlMigrationWarning

if TYPE_CHECKING:
    from collections.abc import Callable

    from pydantic_settings import BaseSettings

SettingsT = TypeVar("SettingsT", bound="BaseSettings")


def _load_from_environment(settings_class: type[SettingsT]) -> SettingsT:
    """Construct a settings group purely from the environment, as the application does."""
    return settings_class()


def _clear_environment(mp: pytest.MonkeyPatch) -> None:
    for k in list(os.environ.keys()):
        mp.delenv(k, raising=False)


def _apply_environment(mp: pytest.MonkeyPatch, env: Mapping[str, str] | None) -> None:
    if env:
        for k, v in env.items():
            mp.setenv(k, v)


@contextlib.contextmanager
def env_context(env: Mapping[str, str] | None = None, *, clear: bool = False) -> Generator[None]:
    """Isolated environment context using pytest monkeypatch."""
    with pytest.MonkeyPatch.context() as mp:
        if clear:
            _clear_environment(mp)
        _apply_environment(mp, env)
        yield


# Every settings group and the environment-variable prefix it documents.
SETTINGS_GROUPS: tuple[tuple[type[BaseSettings], str], ...] = (
    (DatabaseSettings, ""),
    (RedisSettings, ""),
    (PolygonSettings, "POLYGON_"),
    (PolymarketSettings, "POLYMARKET_"),
    (DiscordSettings, "DISCORD_"),
    (TelegramSettings, "TELEGRAM_"),
    (DetectorSettings, "DETECTOR_"),
    (Settings, ""),
)


@pytest.fixture(autouse=True)
def clear_cache() -> Iterator[Callable[[], None]]:
    """Reset the settings singleton around every test and expose the reset for explicit use."""
    clear_settings_cache()
    yield clear_settings_cache
    clear_settings_cache()


class TestSharedDotenvContract:
    """Every settings group must read the one documented `.env` file the same way."""

    @pytest.mark.parametrize("settings_class", [group for group, _ in SETTINGS_GROUPS])
    @pytest.mark.parametrize(
        ("key", "expected"),
        [("env_file", ".env"), ("env_file_encoding", "utf-8"), ("extra", "ignore")],
    )
    def test_group_loads_the_shared_dotenv_and_ignores_unrelated_keys(
        self, settings_class: type[BaseSettings], key: str, expected: str
    ) -> None:
        """Pydantic consumes `model_config` by name; pin the loading policy it reads."""
        # Arrange
        loading_policy = settings_class.model_config

        # Act
        actual = loading_policy.get(key)

        # Assert
        assert actual == expected

    @pytest.mark.parametrize(("settings_class", "env_prefix"), SETTINGS_GROUPS)
    def test_group_uses_its_documented_environment_prefix(
        self, settings_class: type[BaseSettings], env_prefix: str
    ) -> None:
        # Arrange
        loading_policy = settings_class.model_config

        # Act
        actual = loading_policy.get("env_prefix")

        # Assert
        assert actual == env_prefix

    def test_database_settings_hide_credential_bearing_input_in_errors(self) -> None:
        """A rejected DATABASE_URL must not be echoed back with its credential."""
        # Assert
        # Arrange
        # Act
        assert DatabaseSettings.model_config.get("hide_input_in_errors") is True

    def test_one_dotenv_serves_every_group(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Keys owned by other groups in the shared `.env` must be ignored, not rejected."""
        # Arrange
        monkeypatch.chdir(tmp_path)
        (tmp_path / ".env").write_text(
            "DATABASE_URL=postgresql+psycopg://tracker:secret@localhost:5432/research\n"
            "REDIS_URL=redis://localhost:6379\n"
            "POLYGON_RPC_URL=https://polygon.invalid\n"
            "POLYMARKET_WS_URL=wss://polymarket.invalid/ws\n"
            "DISCORD_WEBHOOK_URL=https://discord.invalid/webhook\n"
            "TELEGRAM_BOT_TOKEN=token\n"
            "DETECTOR_ALERT_THRESHOLD=0.9\n"
            "LOG_LEVEL=DEBUG\n",
            encoding="utf-8",
        )
        scrubbed_environment = {
            key: value
            for key, value in os.environ.items()
            if key not in {"DATABASE_URL", "REDIS_URL", "LOG_LEVEL"}
            and not key.startswith(
                ("POLYGON_", "POLYMARKET_", "DISCORD_", "TELEGRAM_", "DETECTOR_")
            )
        }
        # Act
        with env_context(scrubbed_environment, clear=True):
            loaded = [settings_class() for settings_class, _ in SETTINGS_GROUPS]

        # Assert
        assert len(loaded) == len(SETTINGS_GROUPS)


class TestDatabaseSettings:
    """Tests for DatabaseSettings."""

    def test_valid_postgresql_url(self) -> None:
        """Test valid PostgreSQL URL."""
        # Arrange
        with (
            env_context({"DATABASE_URL": "postgresql://user:pass@localhost/db"}),
            pytest.warns(DatabaseUrlMigrationWarning, match="postgresql.*psycopg"),
        ):
            # Act
            settings = _load_from_environment(DatabaseSettings)
        # Assert
        assert settings.url == "postgresql+psycopg://user:pass@localhost/db"

    def test_valid_asyncpg_url(self) -> None:
        """Test valid asyncpg URL."""
        # Arrange
        with (
            env_context({"DATABASE_URL": "postgresql+asyncpg://user:pass@localhost/db"}),
            pytest.warns(DatabaseUrlMigrationWarning, match="asyncpg.*psycopg"),
        ):
            # Act
            settings = _load_from_environment(DatabaseSettings)
        # Assert
        assert settings.url == "postgresql+psycopg://user:pass@localhost/db"

    def test_canonical_url_does_not_warn(self) -> None:
        """Test that the canonical URL is accepted without a migration warning."""
        # Arrange
        with (
            env_context({"DATABASE_URL": "postgresql+psycopg://user:pass@localhost/db"}),
            warnings.catch_warnings(record=True),
        ):
            warnings.simplefilter("always")
            # Act
            settings = _load_from_environment(DatabaseSettings)

        # Assert
        assert settings.url == "postgresql+psycopg://user:pass@localhost/db"

    def test_canonical_url_emits_no_migration_warning(self) -> None:
        # Arrange
        url = "postgresql+psycopg://user:pass@localhost/db"

        # Act
        with env_context({"DATABASE_URL": url}), warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            _load_from_environment(DatabaseSettings)

        # Assert
        assert caught == []

    def test_invalid_url_raises(self) -> None:
        """Test that invalid database URL raises validation error."""
        # Arrange
        with (
            env_context({"DATABASE_URL": "mysql://user:pass@localhost/db"}),
            pytest.raises(ValidationError, match="DATABASE_URL"),
        ):
            # Act / Assert: the context checks the raised error.
            _load_from_environment(DatabaseSettings)

    def test_incompatible_legacy_query_is_redacted(self) -> None:
        """Test that driver migration failures never echo credentials."""
        # Arrange
        secret = "never-print-this-password"
        # Act
        with (
            env_context(
                {
                    "DATABASE_URL": (
                        f"postgresql+asyncpg://user:{secret}@localhost/db"
                        "?prepared_statement_cache_size=0"
                    )
                },
            ),
            pytest.raises(ValidationError) as exc_info,
        ):
            _load_from_environment(DatabaseSettings)

        message = str(exc_info.value)
        # Assert
        assert "prepared_statement_cache_size" in message

    def test_incompatible_legacy_query_hides_password(self) -> None:
        # Arrange
        secret = "never-print-this-password"
        url = f"postgresql+asyncpg://user:{secret}@localhost/db?prepared_statement_cache_size=0"

        # Act
        with env_context({"DATABASE_URL": url}), pytest.raises(ValidationError) as exc_info:
            _load_from_environment(DatabaseSettings)

        # Assert
        assert secret not in str(exc_info.value)


class TestRedisSettings:
    """Tests for RedisSettings."""

    def test_default_url(self) -> None:
        """Test default Redis URL."""
        # Arrange
        with env_context({}, clear=True):
            # Act
            settings = RedisSettings()
            # Assert
            assert settings.url == "redis://localhost:6379"

    def test_custom_url(self) -> None:
        """Test custom Redis URL."""
        # Arrange
        with env_context({"REDIS_URL": "redis://redis:6380"}):
            # Act
            settings = RedisSettings()
            # Assert
            assert settings.url == "redis://redis:6380"

    def test_invalid_url_raises(self) -> None:
        """Test that invalid Redis URL raises validation error."""
        # Arrange
        with (
            env_context({"REDIS_URL": "http://localhost:6379"}),
            pytest.raises(ValidationError, match="redis://"),
        ):
            # Act / Assert: the context checks the raised error.
            RedisSettings()


class TestPolygonSettings:
    """Tests for PolygonSettings."""

    @pytest.mark.parametrize(
        ("attribute", "expected"),
        [("rpc_url", "https://polygon-bor-rpc.publicnode.com"), ("fallback_rpc_url", None)],
    )
    def test_default_rpc_url(self, attribute: str, expected: str | None) -> None:
        # Arrange
        environment: dict[str, str] = {}

        # Act
        with env_context(environment, clear=True):
            settings = PolygonSettings()

        # Assert
        assert getattr(settings, attribute) == expected

    @pytest.mark.parametrize(
        ("attribute", "expected"),
        [
            ("rpc_url", "https://alchemy.io/polygon"),
            ("fallback_rpc_url", "https://backup.polygon.io"),
        ],
    )
    def test_custom_urls(self, attribute: str, expected: str) -> None:
        # Arrange
        environment = {
            "POLYGON_RPC_URL": "https://alchemy.io/polygon",
            "POLYGON_FALLBACK_RPC_URL": "https://backup.polygon.io",
        }

        # Act
        with env_context(environment):
            settings = PolygonSettings()

        # Assert
        assert getattr(settings, attribute) == expected

    def test_invalid_url_raises(self) -> None:
        """Test that invalid RPC URL raises validation error."""
        # Arrange
        with (
            env_context({"POLYGON_RPC_URL": "ws://polygon.io"}),
            pytest.raises(ValidationError, match="HTTP"),
        ):
            # Act / Assert: the context checks the raised error.
            PolygonSettings()

    @pytest.mark.parametrize(
        "bad_url",
        [
            "https://wss://polygon.io",
            "https://http://polygon.io",
            "http://",
            "https://",
            "https:///path",
        ],
    )
    def test_malformed_http_url_diagnostics(self, bad_url: str) -> None:
        """Malformed or multi-protocol URLs must be rejected with actionable diagnostics."""
        # Arrange
        with (
            env_context({"POLYGON_RPC_URL": bad_url}),
            pytest.raises(ValidationError),
        ):
            # Act / Assert: the context checks the raised error.
            PolygonSettings()

    @pytest.mark.parametrize(
        "validator_name",
        ["_validate_http_url", "_validate_websocket_url"],
    )
    @pytest.mark.parametrize("check", ["secret", "url", "reason"])
    def test_nested_scheme_error_never_echoes_the_credential_bearing_url(
        self, validator_name: str, check: str
    ) -> None:
        """The rejection message must not include the supplied URL or its secret."""
        # Arrange
        import polymarket_insider_tracker.config as config_module

        validator = getattr(config_module, validator_name)
        scheme = "https" if validator_name == "_validate_http_url" else "wss"
        secret_url = f"{scheme}://{scheme}://user:TOPSECRET@example.com/hook"

        # Act
        with pytest.raises(ValueError) as exc_info:
            validator(secret_url)

        message = str(exc_info.value)
        checks = {
            "secret": "TOPSECRET" not in message,
            "url": secret_url not in message,
            "reason": "nested scheme" in message,
        }
        # Assert
        assert checks[check]

    def test_validation_error_for_nested_scheme_hides_the_input(self) -> None:
        """The pydantic rendering of the failure must not include the raw input either."""
        # Arrange
        with (
            env_context({"POLYGON_RPC_URL": "https://https://user:TOPSECRET@example.com"}),
            pytest.raises(ValidationError) as exc_info,
        ):
            # Act
            PolygonSettings()

        # Assert
        assert "TOPSECRET" not in str(exc_info.value)

    @pytest.mark.parametrize(
        "validator_name",
        ["_validate_http_url", "_validate_redis_url"],
    )
    @pytest.mark.parametrize("check", ["secret", "url", "reason"])
    def test_invalid_port_rejected_without_echoing_the_token(
        self, validator_name: str, check: str
    ) -> None:
        """A ``host:token`` typo is an invalid port, not a diagnosable endpoint."""
        # Arrange
        import polymarket_insider_tracker.config as config_module

        validator = getattr(config_module, validator_name)
        secret_url = (
            "https://host:PORTSHAPEDTOKEN_R16/v2/x"
            if validator_name == "_validate_http_url"
            else "redis://host:PORTSHAPEDTOKEN_R16/0"
        )

        # Act
        with pytest.raises(ValueError) as exc_info:
            validator(secret_url)

        message = str(exc_info.value)
        checks = {
            "secret": "PORTSHAPEDTOKEN_R16" not in message,
            "url": secret_url not in message,
            "reason": "port" in message.lower(),
        }
        # Assert
        assert checks[check]

    @pytest.mark.parametrize(
        "bad_url",
        [
            "https://host:PORTSHAPEDTOKEN_R16/v2/x",
            "https://host:99999/v2/x",
        ],
    )
    @pytest.mark.parametrize("secret", ["PORTSHAPEDTOKEN_R16", "99999"])
    def test_settings_reject_invalid_port_without_echo(self, bad_url: str, secret: str) -> None:
        """The pydantic rendering of an invalid-port failure hides the raw token."""
        # Arrange
        environment = {"POLYGON_RPC_URL": bad_url}

        # Act
        with (
            env_context(environment),
            pytest.raises(ValidationError) as exc_info,
        ):
            PolygonSettings()

        # Assert
        assert secret not in str(exc_info.value)

    @pytest.mark.parametrize(
        ("validator_name", "secret_url"),
        [
            ("_validate_http_url", "https://user:pw@host:PORT_EXEMPT_SECRET_R18/v2/x"),
            ("_validate_http_url", "https://key@host:PORT_EXEMPT_SECRET_R18/v2/x"),
            ("_validate_http_url", "https://user@[::1]:PORT_EXEMPT_SECRET_R18/v2/x"),
            ("_validate_redis_url", "redis://user@host:PORT_EXEMPT_SECRET_R18/0"),
            ("_validate_redis_url", "redis://:pw@[::1]:PORT_EXEMPT_SECRET_R18/0"),
        ],
    )
    @pytest.mark.parametrize("check", ["secret", "url", "reason"])
    def test_userinfo_and_bracket_shapes_are_not_exempt_from_the_port_check(
        self, validator_name: str, secret_url: str, check: str
    ) -> None:
        """Round-18: the round-16 userinfo/bracket port exemption accepted these shapes.

        A port-position token beside userinfo or an IPv6 bracket then leaked
        verbatim through the redaction netloc mask, so validation must reject
        every such shape with the value-free failure class.
        """
        # Arrange
        import polymarket_insider_tracker.config as config_module

        validator = getattr(config_module, validator_name)

        # Act
        with pytest.raises(ValueError) as exc_info:
            validator(secret_url)

        message = str(exc_info.value)
        checks = {
            "secret": "PORT_EXEMPT_SECRET_R18" not in message,
            "url": secret_url not in message,
            "reason": "port" in message.lower(),
        }
        # Assert
        assert checks[check]

    @pytest.mark.parametrize("check", ["secret", "reason"])
    def test_settings_reject_userinfo_port_shaped_credential_without_echo(self, check: str) -> None:
        """The pydantic rendering of the round-18 shape hides the raw token too."""
        # Arrange
        with (
            env_context({"POLYGON_RPC_URL": "https://user:pw@host:PORT_EXEMPT_SECRET_R18/v2/x"}),
            pytest.raises(ValidationError) as exc_info,
        ):
            # Act
            PolygonSettings()

        message = str(exc_info.value)
        checks = {
            "secret": "PORT_EXEMPT_SECRET_R18" not in message,
            "reason": "port" in message.lower(),
        }
        # Assert
        assert checks[check]


class TestScannableUrlValidation:
    """Round-21 N-R21-2: accepted URLs must survive text-scan redaction whole.

    ``redact_text`` can only mask a credential-bearing endpoint while the
    whole URL stays one scan match. A raw whitespace, control, double-quote,
    or angle character terminates the match, so a configured value carrying
    one would re-emit its tail — possibly a path credential — as prose in
    diagnostic text. No such character is valid raw URI text; every URL
    field now rejects them with a value-free failure class, while the
    URI-valid single quote and percent-encoded forms stay accepted and are
    masked by the text policy.
    """

    SECRET = "SCAN_BOUNDARY_SECRET_R21"

    @pytest.mark.parametrize("separator", ['"', " ", "\t", "\n", "<", ">"])
    @pytest.mark.parametrize(
        ("field", "url_template", "settings_factory"),
        [
            (
                "POLYMARKET_TRADES_URL",
                "https://rpc.invalid/v2/prefix{sep}{secret}",
                PolymarketSettings,
            ),
            ("POLYGON_RPC_URL", "https://rpc.invalid/v2/prefix{sep}{secret}", PolygonSettings),
            ("REDIS_URL", "redis://cache.invalid:6379/0{sep}{secret}", RedisSettings),
            (
                "DATABASE_URL",
                "postgresql+psycopg://tracker@db.invalid:5432/x{sep}{secret}",
                DatabaseSettings,
            ),
            (
                "DISCORD_WEBHOOK_URL",
                "https://discord.invalid/api/webhooks/1/{sep}{secret}",
                DiscordSettings,
            ),
        ],
    )
    @pytest.mark.parametrize("sensitive_value", ["secret", "url"])
    def test_every_url_field_rejects_scan_boundary_characters_without_echo(
        self,
        separator: str,
        field: str,
        url_template: str,
        settings_factory: Callable[[], BaseSettings],
        sensitive_value: str,
    ) -> None:
        # Arrange
        url = url_template.format(sep=separator, secret=self.SECRET)

        # Act
        with env_context({field: url}), pytest.raises(ValidationError) as exc_info:
            settings_factory()

        # Assert
        assert {"secret": self.SECRET, "url": url}[sensitive_value] not in str(exc_info.value)

    @pytest.mark.parametrize("char", ["\x00", "\x1b", "\x7f"])
    def test_control_characters_are_rejected_by_the_shared_check(self, char: str) -> None:
        """Control bytes cannot be set through the environment but must still fail closed."""
        # Arrange
        with pytest.raises(ValueError) as exc_info:
            # Act
            PolygonSettings.model_validate(
                {"POLYGON_RPC_URL": f"https://rpc.invalid/v2/k{char}{self.SECRET}"}
            )

        # Assert
        assert self.SECRET not in str(exc_info.value)

    @pytest.mark.parametrize(
        "tail",
        ["prefix'QUOTE_TAIL", "prefix%27QUOTE_TAIL", "prefix%20QUOTE_TAIL"],
    )
    def test_uri_valid_spellings_stay_accepted(self, tail: str) -> None:
        """The single quote is valid raw URI text; encoded forms stay accepted too."""
        # Arrange
        url = f"https://rpc.invalid/v2/{tail}"

        # Act
        with env_context({"POLYMARKET_TRADES_URL": url}):
            settings = PolymarketSettings()

        # Assert
        assert settings.trades_url == url


TRADES_REPLACEMENT_VARIABLES = (
    "POLYMARKET_TRADES_URL",
    "POLYMARKET_TRADES_COVERAGE",
    "POLYMARKET_TRADES_POLL_INTERVAL_SECONDS",
    "POLYMARKET_TRADES_RECOVERY_HORIZON_SECONDS",
)


class TestPolymarketSettings:
    """Tests for PolymarketSettings."""

    @pytest.mark.parametrize(
        ("attribute", "expected"),
        [
            ("trades_url", "https://data-api.polymarket.com/v2/trades"),
            ("trades_coverage", TradesCoverage.ALL),
            ("trades_poll_interval_seconds", 5),
            ("trades_recovery_horizon_seconds", 600),
            ("ws_url", None),
            ("api_key", None),
        ],
    )
    def test_defaults_need_no_websocket_host(self, attribute: str, expected: object) -> None:
        """The supported source is the documented trades query; nothing WebSocket is required."""
        # Arrange
        with env_context({}, clear=True), warnings.catch_warnings(record=True):
            warnings.simplefilter("always")
            # Act
            settings = PolymarketSettings()

        actual = getattr(settings, attribute)
        checks = {
            "trades_url": actual == expected,
            "trades_coverage": actual is expected,
            "trades_poll_interval_seconds": actual == expected,
            "trades_recovery_horizon_seconds": actual == expected,
            "ws_url": actual is expected,
            "api_key": actual is expected,
        }
        # Assert
        assert checks[attribute]

    def test_defaults_emit_no_warning(self) -> None:
        # Arrange
        environment: dict[str, str] = {}
        # Act
        with env_context(environment, clear=True), warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            PolymarketSettings()
        # Assert
        assert caught == []

    @pytest.mark.parametrize(
        ("attribute", "expected"),
        [
            ("trades_url", "https://trades.invalid/trades"),
            ("trades_coverage", TradesCoverage.TAKER_ONLY),
            ("trades_poll_interval_seconds", 1),
            ("trades_recovery_horizon_seconds", 3600),
        ],
    )
    def test_trades_settings_load_from_the_environment(
        self, attribute: str, expected: object
    ) -> None:
        # Arrange
        with env_context(
            {
                "POLYMARKET_TRADES_URL": "https://trades.invalid/trades",
                "POLYMARKET_TRADES_COVERAGE": "taker-only",
                "POLYMARKET_TRADES_POLL_INTERVAL_SECONDS": "1",
                "POLYMARKET_TRADES_RECOVERY_HORIZON_SECONDS": "3600",
            },
            clear=True,
        ):
            # Act
            settings = PolymarketSettings()

        actual = getattr(settings, attribute)
        checks = {
            "trades_url": actual == expected,
            "trades_coverage": actual is expected,
            "trades_poll_interval_seconds": actual == expected,
            "trades_recovery_horizon_seconds": actual == expected,
        }
        # Assert
        assert checks[attribute]

    @pytest.mark.parametrize(
        ("variable", "value"),
        [
            ("POLYMARKET_TRADES_POLL_INTERVAL_SECONDS", "60"),
            ("POLYMARKET_TRADES_RECOVERY_HORIZON_SECONDS", "60"),
        ],
    )
    def test_trades_range_bounds_are_inclusive(self, variable: str, value: str) -> None:
        # Arrange
        with env_context({variable: value}, clear=True):
            # Act
            settings = PolymarketSettings()

        # Assert
        assert value in {
            str(settings.trades_poll_interval_seconds),
            str(settings.trades_recovery_horizon_seconds),
        }

    @pytest.mark.parametrize(
        ("variable", "value", "match"),
        [
            ("POLYMARKET_TRADES_POLL_INTERVAL_SECONDS", "0", "greater than or equal to 1"),
            ("POLYMARKET_TRADES_POLL_INTERVAL_SECONDS", "61", "less than or equal to 60"),
            ("POLYMARKET_TRADES_RECOVERY_HORIZON_SECONDS", "59", "greater than or equal to 60"),
            ("POLYMARKET_TRADES_RECOVERY_HORIZON_SECONDS", "3601", "less than or equal to 3600"),
            ("POLYMARKET_TRADES_COVERAGE", "makers", "'all' or 'taker-only'"),
            ("POLYMARKET_TRADES_URL", "wss://trades.invalid/trades", "HTTP"),
        ],
    )
    def test_invalid_trades_settings_are_rejected_actionably(
        self, variable: str, value: str, match: str
    ) -> None:
        # Arrange
        with (
            env_context({variable: value}, clear=True),
            pytest.raises(ValidationError, match=match),
        ):
            # Act / Assert: the context checks the raised error.
            PolymarketSettings()

    @pytest.mark.parametrize(
        "check",
        ["ws", "trades", "count", "message", "variable", "unused", "replacements", "host", "type"],
    )
    def test_legacy_websocket_url_warns_once_and_is_never_reinterpreted(self, check: str) -> None:
        # Arrange
        with (
            env_context({"POLYMARKET_WS_URL": "wss://legacy.invalid/ws"}, clear=True),
            warnings.catch_warnings(record=True) as caught,
        ):
            warnings.simplefilter("always")
            # Act
            settings = PolymarketSettings()

        deprecations = [w for w in caught if w.category is WebSocketSettingDeprecationWarning]
        message = str(deprecations[0].message) if deprecations else ""
        checks = {
            "ws": settings.ws_url == "wss://legacy.invalid/ws",
            "trades": settings.trades_url == "https://data-api.polymarket.com/v2/trades",
            "count": len(deprecations) == 1,
            "message": message == websocket_deprecation_message(),
            "variable": "POLYMARKET_WS_URL" in message,
            "unused": "not used" in message,
            "replacements": all(variable in message for variable in TRADES_REPLACEMENT_VARIABLES),
            "host": "legacy.invalid" not in message,
            "type": (
                issubclass(type(deprecations[0].message), UserWarning) if deprecations else False
            ),
        }
        # Assert
        assert checks[check]

    @pytest.mark.parametrize("check", ["present", "value"])
    def test_custom_api_key(self, check: str) -> None:
        """Test custom API key (secret)."""
        # Arrange
        with env_context({"POLYMARKET_API_KEY": "secret-key-123"}):
            # Act
            settings = PolymarketSettings()
            api_key = settings.api_key

        checks = {
            "present": api_key is not None,
            "value": api_key is not None and api_key.get_secret_value() == "secret-key-123",
        }
        # Assert
        assert checks[check]

    def test_invalid_ws_url_raises(self) -> None:
        """Test that invalid WebSocket URL raises validation error."""
        # Arrange
        with (
            env_context({"POLYMARKET_WS_URL": "http://polymarket.com"}),
            pytest.raises(ValidationError, match="ws://"),
        ):
            # Act / Assert: the context checks the raised error.
            PolymarketSettings()

    @pytest.mark.parametrize(
        "bad_ws_url",
        [
            "wss://https://legacy.invalid/ws",
            "ws://wss://legacy.invalid/ws",
            "ws://",
            "wss://",
        ],
    )
    def test_malformed_ws_url_raises(self, bad_ws_url: str) -> None:
        """Test that malformed WebSocket URL raises validation error."""
        # Arrange
        with (
            env_context({"POLYMARKET_WS_URL": bad_ws_url}),
            pytest.raises(ValidationError),
        ):
            # Act / Assert: the context checks the raised error.
            PolymarketSettings()


class TestDiscordSettings:
    """Tests for DiscordSettings."""

    @pytest.mark.parametrize("check", ["enabled", "webhook"])
    def test_disabled_by_default(self, check: str) -> None:
        """Test Discord is disabled when no webhook URL."""
        # Arrange
        with env_context({}, clear=True):
            # Act
            settings = DiscordSettings()
            checks = {"enabled": not settings.enabled, "webhook": settings.webhook_url is None}
        # Assert
        assert checks[check]

    @pytest.mark.parametrize("check", ["enabled", "webhook"])
    def test_enabled_with_webhook(self, check: str) -> None:
        """Test Discord is enabled with webhook URL."""
        # Arrange
        with env_context({"DISCORD_WEBHOOK_URL": "https://discord.com/webhook/123"}):
            # Act
            settings = DiscordSettings()
            checks = {"enabled": settings.enabled, "webhook": settings.webhook_url is not None}
        # Assert
        assert checks[check]


class TestTelegramSettings:
    """Tests for TelegramSettings."""

    def test_disabled_by_default(self) -> None:
        """Test Telegram is disabled when no credentials."""
        # Arrange
        with env_context({}, clear=True):
            # Act
            settings = TelegramSettings()
            # Assert
            assert not settings.enabled

    @pytest.mark.parametrize(
        ("variable", "value"), [("TELEGRAM_BOT_TOKEN", "token123"), ("TELEGRAM_CHAT_ID", "12345")]
    )
    def test_disabled_with_partial_config(self, variable: str, value: str) -> None:
        """Telegram is disabled with only a token or chat ID."""
        # Arrange
        environment = {variable: value}

        # Act
        with env_context(environment):
            settings = TelegramSettings()

        # Assert
        assert not settings.enabled

    def test_enabled_with_full_config(self) -> None:
        """Test Telegram is enabled with both token and chat_id."""
        # Arrange
        with env_context(
            {
                "TELEGRAM_BOT_TOKEN": "token123",
                "TELEGRAM_CHAT_ID": "12345",
            },
        ):
            # Act
            settings = TelegramSettings()
            # Assert
            assert settings.enabled


class TestDetectorSettings:
    """Tests for DetectorSettings."""

    @pytest.mark.parametrize(
        ("attribute", "expected"),
        [("fresh_transaction_boundary", 5), ("size_volume_threshold", 0.02)],
        ids=["fresh_transaction_boundary", "size_volume_threshold"],
    )
    def test_detector_settings_defaults(self, attribute: str, expected: object) -> None:
        """Each detector setting defaults to its documented value."""
        # Arrange
        settings = DetectorSettings()

        # Act
        actual = getattr(settings, attribute)

        # Assert
        assert actual == expected

    @pytest.mark.parametrize(
        ("env_name", "raw", "attribute", "expected"),
        [
            ("DETECTOR_FRESH_TRANSACTION_BOUNDARY", "10", "fresh_transaction_boundary", 10),
            ("DETECTOR_SIZE_VOLUME_THRESHOLD", "0.05", "size_volume_threshold", 0.05),
        ],
        ids=["fresh_transaction_boundary", "size_volume_threshold"],
    )
    def test_detector_settings_env_overrides(
        self,
        monkeypatch: pytest.MonkeyPatch,
        env_name: str,
        raw: str,
        attribute: str,
        expected: object,
    ) -> None:
        """Each environment variable overrides its detector setting."""
        # Arrange
        monkeypatch.setenv(env_name, raw)
        settings = DetectorSettings()

        # Act
        actual = getattr(settings, attribute)

        # Assert
        assert actual == expected

    def test_detector_settings_size_volume_threshold_ratio_above_one_allowed(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Ratio > 1.0 like 1.5 is allowed per R03."""
        # Arrange
        monkeypatch.setenv("DETECTOR_SIZE_VOLUME_THRESHOLD", "1.5")
        # Act
        settings = DetectorSettings()
        # Assert
        assert settings.size_volume_threshold == 1.5

    @pytest.mark.parametrize("value", [0, -1, 2**53, True, False])
    def test_detector_settings_invalid_fresh_transaction_boundary(self, value: object) -> None:
        """Test rejection of non-positive, overflowing, or boolean values."""
        # Arrange
        with pytest.raises(ValidationError):
            # Act / Assert: the context checks the raised error.
            DetectorSettings.model_validate({"DETECTOR_FRESH_TRANSACTION_BOUNDARY": value})

    @pytest.mark.parametrize(
        "value", [0.0, -0.01, float("nan"), float("inf"), float("-inf"), True, False]
    )
    def test_detector_settings_invalid_size_volume_threshold(self, value: object) -> None:
        """Test rejection of non-positive, non-finite, or boolean values."""
        # Arrange
        with pytest.raises(ValidationError):
            # Act / Assert: the context checks the raised error.
            DetectorSettings.model_validate({"DETECTOR_SIZE_VOLUME_THRESHOLD": value})


class TestSettings:
    """Tests for main Settings class."""

    @pytest.mark.parametrize("check", ["database", "redis"])
    def test_loads_with_required_vars(self, check: str) -> None:
        """Test settings load with required environment variables."""
        # Arrange
        with env_context(
            {
                "DATABASE_URL": "postgresql://user:pass@localhost/db",
                "REDIS_URL": "redis://localhost:6379",
            },
        ):
            # Act
            settings = Settings()
            checks = {
                "database": settings.database.url == "postgresql+psycopg://user:pass@localhost/db",
                "redis": settings.redis.url == "redis://localhost:6379",
            }
        # Assert
        assert checks[check]

    def test_default_log_level(self) -> None:
        """Test default log level is INFO."""
        # Arrange
        with env_context(
            {"DATABASE_URL": "postgresql://user:pass@localhost/db"},
        ):
            # Act
            settings = Settings()
            # Assert
            assert settings.log_level == "INFO"

    def test_custom_log_level(self) -> None:
        """Test custom log level."""
        # Arrange
        with env_context(
            {
                "DATABASE_URL": "postgresql://user:pass@localhost/db",
                "LOG_LEVEL": "DEBUG",
            },
        ):
            # Act
            settings = Settings()
            # Assert
            assert settings.log_level == "DEBUG"

    def test_invalid_log_level_raises(self) -> None:
        """Test invalid log level raises validation error."""
        # Arrange
        with (
            env_context(
                {
                    "DATABASE_URL": "postgresql://user:pass@localhost/db",
                    "LOG_LEVEL": "TRACE",
                },
            ),
            pytest.raises(ValidationError),
        ):
            # Act / Assert: the context checks the raised error.
            Settings()

    def test_health_port_validation(self) -> None:
        """Test health port must be valid port number."""
        # Arrange
        with (
            env_context(
                {
                    "DATABASE_URL": "postgresql://user:pass@localhost/db",
                    "HEALTH_PORT": "99999",
                },
            ),
            pytest.raises(ValidationError, match="65535"),
        ):
            # Act / Assert: the context checks the raised error.
            Settings()

    def test_get_logging_level(self) -> None:
        """Test get_logging_level returns numeric level."""
        # Arrange
        import logging

        # Act
        with env_context(
            {
                "DATABASE_URL": "postgresql://user:pass@localhost/db",
                "LOG_LEVEL": "WARNING",
            },
        ):
            settings = Settings()
            # Assert
            assert settings.get_logging_level() == logging.WARNING

    @pytest.mark.parametrize("check", ["type", "secret", "mask", "user"])
    def test_redacted_summary(self, check: str) -> None:
        """Test redacted_summary masks sensitive data."""
        # Arrange
        with env_context(
            {
                "DATABASE_URL": "postgresql://user:secretpass@localhost/db",
                "REDIS_URL": "redis://localhost:6379",
            },
        ):
            # Act
            settings = Settings()
            summary = settings.redacted_summary()

            # Database password should be redacted
            db_url = summary["database_url"]
            checks = {
                "type": isinstance(db_url, str),
                "secret": isinstance(db_url, str) and "secretpass" not in db_url,
                "mask": isinstance(db_url, str) and "***" in db_url,
                "user": isinstance(db_url, str) and "user" in db_url,
            }
            # Assert
            assert checks[check]

    def test_redacted_summary_describes_the_trades_source(self) -> None:
        """The polymarket block names the supported source and the legacy disposition."""
        # Arrange
        with env_context(
            {"DATABASE_URL": "postgresql+psycopg://user:pass@localhost/db"}, clear=True
        ):
            # Act
            summary = Settings().redacted_summary()["polymarket"]

        # Assert
        assert summary == {
            # Fail-closed path redaction masks even this benign path segment;
            # the host still identifies the supported trades source.
            "trades_url": "https://data-api.polymarket.com/***path***",
            "coverage": "all",
            "poll_interval_seconds": "5",
            "recovery_horizon_seconds": "600",
            "ws_url": "(not set)",
            "api_key": "(not set)",
        }

    @pytest.mark.parametrize("check", ["type", "ws", "key", "host", "secret"])
    def test_redacted_summary_marks_a_set_legacy_url_without_its_value(self, check: str) -> None:
        # Arrange
        with (
            env_context(
                {
                    "DATABASE_URL": "postgresql+psycopg://user:pass@localhost/db",
                    "POLYMARKET_WS_URL": "wss://legacy.invalid/ws",
                    "POLYMARKET_API_KEY": "secret",
                },
                clear=True,
            ),
            pytest.warns(WebSocketSettingDeprecationWarning),
        ):
            # Act
            summary = Settings().redacted_summary()["polymarket"]

        checks = {
            "type": isinstance(summary, dict),
            "ws": isinstance(summary, dict) and summary["ws_url"] == "(deprecated, set)",
            "key": isinstance(summary, dict) and summary["api_key"] == "(set)",
            "host": "legacy.invalid" not in str(summary),
            "secret": "secret" not in str(summary),
        }
        # Assert
        assert checks[check]

    @pytest.mark.parametrize(
        "check",
        [
            "rpc_secret",
            "trades_user",
            "trades_query",
            "rpc_host",
            "trades_host",
            "rpc_path",
            "fallback_path",
            "primary_host",
            "fallback_host",
        ],
    )
    def test_redacted_summary_masks_rpc_and_trades_credentials(self, check: str) -> None:
        """Round-4 finding 6: RPC and trades URLs were returned verbatim, leaking
        userinfo and query-string credentials through the "redacted" summary.

        Round-10 extends the same boundary to credential-bearing endpoint path
        segments: a dedicated-provider path credential must not survive the
        primary or fallback RPC summary either.
        """
        # Arrange
        rpc_secret = "rpc-userinfo-secret"
        trades_user_secret = "trades-userinfo-secret"
        trades_query_secret = "trades-query-secret"
        rpc_path_secret = "rpc-path-segment-secret-r10"
        fallback_path_secret = "fallback-path-segment-secret-r10"
        # Act
        with env_context(
            {
                "DATABASE_URL": "postgresql+psycopg://user:pass@localhost/db",
                "POLYGON_RPC_URL": f"https://{rpc_secret}@rpc.example.com",
                "POLYGON_FALLBACK_RPC_URL": f"https://user:{rpc_secret}@fallback.example.com",
                "POLYMARKET_TRADES_URL": (
                    f"https://user:{trades_user_secret}@data.example.com"
                    f"?apikey={trades_query_secret}"
                ),
            },
            clear=True,
        ):
            summary = Settings().redacted_summary()

        flattened = str(summary)

        with env_context(
            {
                "DATABASE_URL": "postgresql+psycopg://user:pass@localhost/db",
                "POLYGON_RPC_URL": f"https://primary.example/v2/{rpc_path_secret}",
                "POLYGON_FALLBACK_RPC_URL": f"https://fallback.example/v2/{fallback_path_secret}",
            },
            clear=True,
        ):
            path_summary = Settings().redacted_summary()

        flattened_paths = str(path_summary)
        checks = {
            "rpc_secret": rpc_secret not in flattened,
            "trades_user": trades_user_secret not in flattened,
            "trades_query": trades_query_secret not in flattened,
            "rpc_host": "rpc.example.com" in flattened,
            "trades_host": "data.example.com" in flattened,
            "rpc_path": rpc_path_secret not in flattened_paths,
            "fallback_path": fallback_path_secret not in flattened_paths,
            "primary_host": "primary.example" in flattened_paths,
            "fallback_host": "fallback.example" in flattened_paths,
        }
        # Assert
        assert checks[check]


class TestGetSettings:
    """Tests for get_settings singleton."""

    def test_returns_same_instance(self) -> None:
        """Test get_settings returns cached instance."""
        # Arrange
        with env_context(
            {"DATABASE_URL": "postgresql://user:pass@localhost/db"},
        ):
            # Act
            settings1 = get_settings()
            settings2 = get_settings()
            # Assert
            assert settings1 is settings2

    @pytest.mark.parametrize("check", ["before", "after", "identity"])
    def test_clear_cache_allows_reload(self, clear_cache: Callable[[], None], check: str) -> None:
        """Test clear_settings_cache allows reloading settings."""
        # Arrange
        with env_context(
            {
                "DATABASE_URL": "postgresql://user:pass@localhost/db",
                "LOG_LEVEL": "INFO",
            },
        ):
            # Act
            settings1 = get_settings()

        clear_cache()

        with env_context(
            {
                "DATABASE_URL": "postgresql://user:pass@localhost/db",
                "LOG_LEVEL": "DEBUG",
            },
        ):
            settings2 = get_settings()
            checks = {
                "before": settings1.log_level == "INFO",
                "after": settings2.log_level == "DEBUG",
                "identity": settings1 is not settings2,
            }
            # Assert
            assert checks[check]
