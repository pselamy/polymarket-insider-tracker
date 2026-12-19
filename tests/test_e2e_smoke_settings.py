"""Offline checks for smoke runner service settings."""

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
    assert require_loopback("redis://127.0.0.1:6379", "Redis") is None
