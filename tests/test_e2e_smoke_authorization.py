"""Offline checks for smoke-run authorization prerequisites."""

import pytest
from hypothesis import given
from hypothesis import strategies as st
from scripts.e2e_smoke.authorization import Authorization


def test_default_duration() -> None:
    # Arrange / Act
    authorization = Authorization("approval", 3500)

    # Assert
    assert authorization.minutes == 30


@pytest.mark.parametrize("reference", ["", "  ", "\n\t"])
def test_empty_authorization_is_refused(reference: str) -> None:
    # Assert
    # Arrange / Act
    with pytest.raises(ValueError, match="authorization reference"):
        Authorization(reference, 3500)


@given(st.integers().filter(lambda value: value != 3500))
def test_other_budgets_are_refused(budget: int) -> None:
    # Assert
    # Arrange / Act
    with pytest.raises(ValueError, match="request budget"):
        Authorization("approval", budget)


@pytest.mark.parametrize("minutes", [0, -1, float("nan"), float("inf")])
def test_invalid_duration_is_refused(minutes: float) -> None:
    # Assert
    # Arrange / Act
    with pytest.raises(ValueError, match="minutes"):
        Authorization("approval", 3500, minutes)
