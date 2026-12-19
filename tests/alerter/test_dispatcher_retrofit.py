"""Focused dispatcher behavior and mutation regression tests."""

import pytest
from hypothesis import given
from hypothesis import strategies as st

from polymarket_insider_tracker.alerter.dispatcher import AlertDispatcher


@pytest.mark.parametrize(
    ("name", "expected"),
    [("failure_threshold", 5), ("recovery_timeout_seconds", 60), ("half_open_max_attempts", 3)],
)
def test_circuit_defaults(name: str, expected: int) -> None:
    # Arrange
    dispatcher = AlertDispatcher([])

    # Act
    actual = getattr(dispatcher, name)

    # Assert
    assert actual == expected


def test_send_deadline_rejection_explains_claim_lifetime() -> None:
    # Arrange
    deadline = 10

    # Act
    with pytest.raises(ValueError) as error:
        AlertDispatcher([], send_deadline_seconds=deadline, claim_ttl_seconds=deadline)

    # Assert
    assert str(error.value) == (
        "send_deadline_seconds must be smaller than claim_ttl_seconds so a"
        " send attempt can never outlive its in-flight claim"
    )


@given(st.lists(st.sampled_from(["duplicate", "delivered", "failed", "ambiguous_timeout"])))
def test_disposition_is_invariant_under_channel_order(statuses: list[str]) -> None:
    # Arrange
    reversed_statuses = list(reversed(statuses))

    # Act
    disposition = AlertDispatcher._compute_disposition(statuses)

    # Assert
    assert disposition == AlertDispatcher._compute_disposition(reversed_statuses)
