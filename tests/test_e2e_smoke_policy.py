"""Offline tests of the smoke harness destination and budget policy."""

import pytest
from hypothesis import given
from hypothesis import strategies as st
from scripts.e2e_smoke.policy import CAPS, Budget, Refused, destination

POLYGON = "https://polygon-rpc.com/"


@pytest.mark.parametrize(
    ("method", "url", "expected"),
    [
        ("GET", "https://data-api.polymarket.com/v2/trades?limit=1", "trades"),
        ("GET", "https://gamma-api.polymarket.com/markets", "gamma"),
        ("POST", POLYGON, "polygon"),
    ],
)
def test_allowed_destination(method: str, url: str, expected: str) -> None:
    result = destination(method, url, POLYGON)

    assert result == expected


def test_default_polygon_url_matches_httpx_normalized_path() -> None:
    result = destination("POST", "https://polygon-rpc.com/", "https://polygon-rpc.com")

    assert result == "polygon"


@given(st.text(alphabet="abcdefghijklmnopqrstuvwxyz", min_size=1))
def test_unlisted_hosts_are_refused(host: str) -> None:
    with pytest.raises(Refused):
        destination("GET", f"https://{host}.example/v2/trades", POLYGON)


@pytest.mark.parametrize("name", list(CAPS))
def test_last_slot_is_available(name: str) -> None:
    budget = Budget()
    for _ in range(CAPS[name] - 1):
        budget.reserve(name)

    result = budget.reserve(name)

    assert result == CAPS[name]


@pytest.mark.parametrize("name", list(CAPS))
def test_exhausted_budget_stays_closed(name: str) -> None:
    budget = Budget()
    for _ in range(CAPS[name]):
        budget.reserve(name)

    with pytest.raises(Refused):
        budget.reserve(name)
