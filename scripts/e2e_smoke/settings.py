"""Validate settings before starting the guarded pipeline."""

from __future__ import annotations

from urllib.parse import urlsplit

from polymarket_insider_tracker.config import Settings


def require_loopback(url: str, name: str) -> None:
    parsed = urlsplit(url)
    if parsed.hostname not in {"127.0.0.1", "::1"} or parsed.query or parsed.fragment:
        raise ValueError(f"{name} must use a numeric loopback address")


def validate_settings(settings: Settings) -> None:
    """Reject configurations that could escape the guarded request paths."""
    if settings.polygon.fallback_rpc_url is not None:
        raise ValueError("POLYGON_FALLBACK_RPC_URL must be unset")
    require_loopback(settings.redis.url, "Redis")
    require_loopback(settings.database.url, "database")


def isolated_settings(settings: Settings) -> Settings:
    """Remove configured delivery channels before assembling any collaborators."""
    validate_settings(settings)
    return settings.model_copy(
        update={
            "discord": settings.discord.model_copy(update={"webhook_url": None}),
            "telegram": settings.telegram.model_copy(update={"bot_token": None, "chat_id": None}),
            "health_host": "127.0.0.1",
            "detector": settings.detector.model_copy(update={"alert_threshold": 0.4}),
        }
    )
