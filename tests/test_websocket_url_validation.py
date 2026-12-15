"""Issue #93 validation of the deprecated `POLYMARKET_WS_URL` setting, property-based.

The setting is accepted with a `ws://`/`wss://` scheme, warned about, and never used. Each test
asserts one property over a generated space of URL variants (scheme case mixing, nested-scheme
depth and position, fragments) through the real `PolymarketSettings` validation boundary.
"""

from __future__ import annotations

import string
import warnings

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st
from pydantic import ValidationError

from polymarket_insider_tracker.config import (
    PolymarketSettings,
    WebSocketSettingDeprecationWarning,
)

settings.register_profile(
    "repo",
    derandomize=True,
    max_examples=100,
    deadline=None,
    suppress_health_check=[HealthCheck.too_slow],
)
settings.load_profile("repo")

NESTED_SCHEME_NAMES = ("http:", "https:", "ws:", "wss:")
FRAGMENT_ALPHABET = string.ascii_letters + string.digits + "-._~!$&'()*+,;=:@/?"
HOST_LABEL = st.from_regex(r"[a-z][a-z0-9]{0,11}", fullmatch=True)


def _rejection(url: str) -> str:
    """The settings rejection text for `POLYMARKET_WS_URL=url`, or `""` when it is accepted."""
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", WebSocketSettingDeprecationWarning)
        try:
            PolymarketSettings.model_validate({"POLYMARKET_WS_URL": url})
        except ValidationError as exc:
            return str(exc)
    return ""


def _case_variant(token: str) -> st.SearchStrategy[str]:
    """Every case mixing of `token`: each character independently upper or lower."""
    flags = st.lists(st.booleans(), min_size=len(token), max_size=len(token))
    return flags.map(
        lambda upper: "".join(c.upper() if up else c for c, up in zip(token, upper, strict=True))
    )


def _nested_chain(tokens: list[str]) -> str:
    """`tokens` as a chain of nested scheme prefixes, e.g. `HTTPS://WS://`."""
    return "".join(f"{token}//" for token in tokens)


@given(
    scheme=st.sampled_from(NESTED_SCHEME_NAMES).flatmap(_case_variant),
    depth=st.integers(min_value=1, max_value=3),
    in_path=st.booleans(),
)
def test_a_nested_scheme_is_rejected_in_any_case_at_any_depth_and_position(
    scheme: str, depth: int, in_path: bool
) -> None:
    # Arrange
    nested = _nested_chain([scheme] * depth)
    url = (
        f"wss://data-api.polymarket.com/{nested}x"
        if in_path
        else f"wss://{nested}data-api.polymarket.com"
    )

    # Act
    message = _rejection(url)

    # Assert
    assert "nested scheme" in message


@pytest.mark.parametrize(
    "url",
    [
        "wss://https://data-api.polymarket.com",
        "wss://HTTPS://data-api.polymarket.com",
        "wss://Https://data-api.polymarket.com",
    ],
    ids=["lower", "upper", "mixed"],
)
def test_the_issue_93_shape_is_rejected_in_every_case_variant(url: str) -> None:
    # Act
    message = _rejection(url)

    # Assert
    assert "nested scheme" in message


@given(fragment=st.text(alphabet=FRAGMENT_ALPHABET, min_size=0, max_size=20))
def test_a_fragment_is_rejected(fragment: str) -> None:
    # Arrange
    url = f"wss://data-api.polymarket.com/ws#{fragment}"

    # Act
    message = _rejection(url)

    # Assert
    assert "fragment" in message


@given(
    labels=st.lists(HOST_LABEL, min_size=1, max_size=3),
    port=st.none() | st.integers(min_value=1, max_value=65535),
)
def test_a_websocket_host_without_a_nested_scheme_is_accepted(
    labels: list[str], port: int | None
) -> None:
    # Arrange
    host = ".".join([*labels, "com"])
    authority = host if port is None else f"{host}:{port}"
    url = f"wss://{authority}/ws"

    # Act
    message = _rejection(url)

    # Assert
    assert message == ""
