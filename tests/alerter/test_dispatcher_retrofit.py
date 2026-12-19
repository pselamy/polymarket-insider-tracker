"""Focused dispatcher behavior and mutation regression tests."""

from datetime import UTC, datetime, timedelta

import pytest
from hypothesis import given
from hypothesis import strategies as st

from polymarket_insider_tracker.alerter.dispatcher import AlertDispatcher, CircuitBreakerState
from tests.fakes import FakeAlertChannel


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


@pytest.mark.parametrize(
    ("field", "expected"),
    [
        ("success_count", 0),
        ("failure_count", 0),
        ("channel_results", {"first": False, "second": False}),
        ("channel_statuses", {"first": "dry_run", "second": "dry_run"}),
        ("disposition", "dry_run"),
        ("dry_run", True),
    ],
)
def test_dry_run_result_fields(field: str, expected: object) -> None:
    # Arrange
    dispatcher = AlertDispatcher([FakeAlertChannel("first"), FakeAlertChannel("second")])

    # Act
    result = dispatcher._create_dry_run_result()

    # Assert
    assert getattr(result, field) == expected


@pytest.mark.parametrize(
    ("field", "expected"),
    [
        ("failure_count", 0),
        ("is_open", False),
        ("half_open_attempts", 0),
        ("last_failure_time", None),
    ],
)
def test_success_resets_each_circuit_field(field: str, expected: object) -> None:
    # Arrange
    dispatcher = AlertDispatcher([FakeAlertChannel("alerts")])
    dispatcher._circuit_state["alerts"] = CircuitBreakerState(4, datetime.now(UTC), True, 2)

    # Act
    dispatcher._record_success("alerts")

    # Assert
    assert getattr(dispatcher._circuit_state["alerts"], field) == expected


@pytest.mark.parametrize(
    ("elapsed", "attempts", "expected"),
    [(30, 0, False), (120, 2, True), (120, 3, False)],
)
def test_open_circuit_requires_recovery_time_and_available_attempt(
    elapsed: int, attempts: int, expected: bool
) -> None:
    # Arrange
    dispatcher = AlertDispatcher([FakeAlertChannel("alerts")])
    dispatcher._circuit_state["alerts"] = CircuitBreakerState(
        5, datetime.now(UTC) - timedelta(seconds=elapsed), True, attempts
    )

    # Act
    result = dispatcher._should_attempt("alerts")

    # Assert
    assert result is expected
