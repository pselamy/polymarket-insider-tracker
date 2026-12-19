"""Focused dispatcher behavior and mutation regression tests."""

import logging
from datetime import UTC, datetime, timedelta, tzinfo

import pytest
from hypothesis import given
from hypothesis import strategies as st

import polymarket_insider_tracker.alerter.dispatcher as dispatcher_module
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


def test_circuit_allows_attempt_at_recovery_boundary(monkeypatch: pytest.MonkeyPatch) -> None:
    # Arrange
    now = datetime(2026, 1, 1, tzinfo=UTC)

    class FixedClock(datetime):
        @classmethod
        def now(cls, tz: tzinfo | None = None) -> datetime:
            return now.astimezone(tz)

    monkeypatch.setattr(dispatcher_module, "datetime", FixedClock)
    dispatcher = AlertDispatcher([FakeAlertChannel("alerts")])
    dispatcher._circuit_state["alerts"] = CircuitBreakerState(
        5, now - timedelta(seconds=60), True, 0
    )

    # Act
    result = dispatcher._should_attempt("alerts")

    # Assert
    assert result is True


def test_half_open_attempt_log_identifies_attempt(caplog: pytest.LogCaptureFixture) -> None:
    # Arrange
    dispatcher = AlertDispatcher([FakeAlertChannel("alerts")])
    dispatcher._circuit_state["alerts"] = CircuitBreakerState(
        5, datetime.now(UTC) - timedelta(seconds=120), True, 1
    )
    caplog.set_level(logging.INFO, logger=dispatcher_module.__name__)

    # Act
    dispatcher._should_attempt("alerts")

    # Assert
    assert "Circuit half-open for alerts, attempt 2" in caplog.messages


def test_success_logs_circuit_closure(caplog: pytest.LogCaptureFixture) -> None:
    # Arrange
    dispatcher = AlertDispatcher([FakeAlertChannel("alerts")])
    caplog.set_level(logging.DEBUG, logger=dispatcher_module.__name__)

    # Act
    dispatcher._record_success("alerts")

    # Assert
    assert "Circuit closed for alerts" in caplog.messages


@given(wallet=st.one_of(st.none(), st.text()), market=st.one_of(st.none(), st.text()))
def test_missing_assessment_uses_explicit_identity(wallet: str | None, market: str | None) -> None:
    # Arrange
    expected = (wallet or "", market or "")

    # Act
    identity = AlertDispatcher._extract_wallet_market(wallet, market, None)

    # Assert
    assert identity == expected


def test_half_open_failure_increments_attempt_count() -> None:
    # Arrange
    dispatcher = AlertDispatcher([FakeAlertChannel("alerts")])
    dispatcher._circuit_state["alerts"] = CircuitBreakerState(5, datetime.now(UTC), True, 1)

    # Act
    dispatcher._record_failure("alerts")

    # Assert
    assert dispatcher._circuit_state["alerts"].half_open_attempts == 2


def test_threshold_failure_logs_circuit_open(caplog: pytest.LogCaptureFixture) -> None:
    # Arrange
    dispatcher = AlertDispatcher([FakeAlertChannel("alerts")], failure_threshold=2)
    dispatcher._circuit_state["alerts"] = CircuitBreakerState(failure_count=1)
    caplog.set_level(logging.WARNING, logger=dispatcher_module.__name__)

    # Act
    dispatcher._record_failure("alerts")

    # Assert
    assert "Circuit opened for alerts after 2 failures" in caplog.messages
