"""Focused configuration validation and summary regression cases."""

import re
from collections.abc import Callable

import pytest
from hypothesis import given
from hypothesis import strategies as st
from pydantic import SecretStr

import polymarket_insider_tracker.config as config_module
from polymarket_insider_tracker.config import websocket_deprecation_message


@pytest.mark.parametrize(
    ("validator", "value", "message"),
    [
        (
            "_validate_http_url",
            "http://host/ bad",
            "RPC URL contains raw whitespace, control, or quote/angle characters",
        ),
        ("_validate_http_url", "ftp://host", "RPC URL must be an HTTP(S) endpoint"),
        ("_validate_http_url", "http:///path", "RPC URL must include a valid hostname"),
        ("_validate_http_url", "http://host:no", "RPC URL has an invalid port"),
        (
            "_validate_http_url",
            "http://ws:secret@host",
            "RPC URL contains a malformed nested scheme in its host component",
        ),
        (
            "_validate_redis_url",
            "redis://host/ bad",
            "REDIS_URL contains raw whitespace, control, or quote/angle characters",
        ),
        ("_validate_redis_url", "http://host", "REDIS_URL must start with redis://"),
        ("_validate_redis_url", "redis:///path", "REDIS_URL must include a valid hostname"),
        ("_validate_redis_url", "redis://host:no", "REDIS_URL has an invalid port"),
        ("_validate_websocket_url", "http://host", "WebSocket URL must start with ws:// or wss://"),
        ("_validate_websocket_url", "ws://host/#part", "WebSocket URL must not contain a fragment"),
        (
            "_validate_websocket_url",
            "ws://host/path/http://other",
            "WebSocket URL contains a malformed nested scheme in its host component",
        ),
        (
            "_validate_webhook_url_secret",
            SecretStr("https://host/ bad"),
            "DISCORD_WEBHOOK_URL contains raw whitespace, control, or quote/angle characters",
        ),
        ("_reject_bool_int", True, "value must be an integer, not boolean"),
        ("_reject_bool_float", True, "value must be a float, not boolean"),
    ],
)
def test_validation_errors_identify_the_failure(
    validator: str, value: object, message: str
) -> None:
    # Arrange
    expected = f"^{re.escape(message)}$"
    validate: Callable[[object], object] = getattr(config_module, validator)
    # Act / Assert
    with pytest.raises(ValueError, match=expected):
        validate(value)


@pytest.mark.parametrize("validator_name", ["_reject_bool_int"])
@given(value=st.integers())
def test_integer_validator_preserves_non_boolean_integers(value: int, validator_name: str) -> None:
    # Arrange / Act
    result = getattr(config_module, validator_name)(value)
    # Assert
    assert result == value


def test_websocket_deprecation_message_lists_replacements() -> None:
    # Arrange / Act
    result = websocket_deprecation_message()
    # Assert
    assert result == (
        "POLYMARKET_WS_URL is deprecated and not used for trade acquisition; the tracker polls "
        "the documented public trades query. Remove it and configure "
        "POLYMARKET_TRADES_URL, POLYMARKET_TRADES_COVERAGE, "
        "POLYMARKET_TRADES_POLL_INTERVAL_SECONDS, POLYMARKET_TRADES_RECOVERY_HORIZON_SECONDS instead."
    )


@pytest.mark.parametrize("validator_name", ["_nonblank_health_host"])
def test_blank_health_host_error_is_actionable(validator_name: str) -> None:
    # Arrange
    validator = getattr(config_module, validator_name)

    # Act / Assert
    with pytest.raises(ValueError, match="^HEALTH_HOST must not be blank$"):
        validator("   ")


@pytest.mark.parametrize("warning_name", ["_warn_about_deprecated_websocket_url"])
def test_websocket_warning_points_to_its_caller(
    monkeypatch: pytest.MonkeyPatch, warning_name: str
) -> None:
    # Arrange
    import warnings

    warn = getattr(config_module, warning_name)

    levels: list[int] = []

    def capture_warning(_message: object, _category: type[Warning], *, stacklevel: int = 1) -> None:
        levels.append(stacklevel)

    monkeypatch.setattr(warnings, "warn", capture_warning)

    # Act
    warn("wss://example.test")

    # Assert
    assert levels == [2]


def test_default_summary_contains_every_public_field(monkeypatch: pytest.MonkeyPatch) -> None:
    # Arrange
    import os

    from polymarket_insider_tracker.config import Settings

    for name in tuple(os.environ):
        if name.startswith(
            (
                "DATABASE_",
                "REDIS_",
                "POLYGON_",
                "POLYMARKET_",
                "DISCORD_",
                "TELEGRAM_",
                "DETECTOR_",
                "HEALTH_",
            )
        ) or name in {"LOG_LEVEL", "DRY_RUN"}:
            monkeypatch.delenv(name)
    monkeypatch.setenv("DATABASE_URL", "postgresql+psycopg://user:password@localhost/db")
    settings = Settings()

    # Act
    result = settings.redacted_summary()

    # Assert
    assert result == {
        "database_url": "postgresql+psycopg://user:***@localhost/***path***",
        "redis_url": "redis://localhost:6379",
        "polygon": {
            "rpc_url": "https://polygon-bor-rpc.publicnode.com",
            "fallback_rpc_url": "(not set)",
        },
        "polymarket": {
            "trades_url": "https://data-api.polymarket.com/***path***",
            "coverage": "all",
            "poll_interval_seconds": "5",
            "recovery_horizon_seconds": "600",
            "ws_url": "(not set)",
            "api_key": "(not set)",
        },
        "discord_enabled": "False",
        "telegram_enabled": "False",
        "log_level": "INFO",
        "health_host": "0.0.0.0",
        "health_port": "8080",
        "dry_run": "False",
    }
