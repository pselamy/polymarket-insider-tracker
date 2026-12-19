"""Offline checks for smoke-run authorization prerequisites."""

import pytest
from hypothesis import given
from hypothesis import strategies as st
from scripts.e2e_smoke.authorization import Authorization


def test_default_duration() -> None:
    authorization = Authorization("approval", 3200)

    assert authorization.minutes == 30


@pytest.mark.parametrize("reference", ["", "  ", "\n\t"])
def test_empty_authorization_is_refused(reference: str) -> None:
    with pytest.raises(ValueError, match="authorization reference"):
        Authorization(reference, 3200)


@given(st.integers().filter(lambda value: value != 3200))
def test_other_budgets_are_refused(budget: int) -> None:
    with pytest.raises(ValueError, match="request budget"):
        Authorization("approval", budget)


@pytest.mark.parametrize("minutes", [0, -1, float("nan"), float("inf")])
def test_invalid_duration_is_refused(minutes: float) -> None:
    with pytest.raises(ValueError, match="minutes"):
        Authorization("approval", 3200, minutes)
