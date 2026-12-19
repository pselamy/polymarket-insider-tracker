"""Offline checks for smoke runner service settings."""

from urllib.parse import urlsplit

import pytest
from scripts.e2e_smoke.settings import require_loopback


@pytest.mark.parametrize(
    "url",
    [
        "redis://example.com:6379",
        "redis://localhost:6379",
        "redis://127.0.0.1:6379?host=example.com",
    ],
)
def test_non_numeric_loopback_is_refused(url: str) -> None:
    with pytest.raises(ValueError, match="numeric loopback"):
        require_loopback(url, "Redis")


def test_numeric_loopback_is_accepted() -> None:
    url = "redis://127.0.0.1:6379"

    require_loopback(url, "Redis")

    assert urlsplit(url).hostname == "127.0.0.1"


def test_fallback_rpc_is_refused() -> None:
    from scripts.e2e_smoke.settings import validate_settings

    from polymarket_insider_tracker.config import DatabaseSettings, PolygonSettings, Settings

    settings = Settings.model_construct(
        database=DatabaseSettings.model_construct(url="postgresql://127.0.0.1/test"),
        polygon=PolygonSettings.model_construct(fallback_rpc_url="https://example.com/"),
    )

    with pytest.raises(ValueError, match="POLYGON_FALLBACK_RPC_URL"):
        validate_settings(settings)
