"""Focused dispatcher behavior and mutation regression tests."""

import asyncio
import logging
from datetime import UTC, datetime, timedelta, tzinfo
from typing import Self

import pytest
from fakeredis import FakeAsyncRedis
from hypothesis import given
from hypothesis import strategies as st

import polymarket_insider_tracker.alerter.dispatcher as dispatcher_module
from polymarket_insider_tracker.alerter.dispatcher import AlertDispatcher, CircuitBreakerState
from polymarket_insider_tracker.alerter.history import AlertHistory
from polymarket_insider_tracker.alerter.models import FormattedAlert
from tests.fakes import FakeAlertChannel
from tests.fakes.redis_history import DelegatingPipeline, DelegatingRedis


class InspectableDispatcher(AlertDispatcher):
    """Expose protected dispatcher operations for focused behavioral tests."""

    abandon_send = AlertDispatcher._abandon_send
    check_channel_suppression = AlertDispatcher._check_channel_suppression
    claim_channel = AlertDispatcher._claim_channel
    create_dry_run_result = AlertDispatcher._create_dry_run_result
    execute_channel_send = AlertDispatcher._execute_channel_send
    guard_abandoned_send = AlertDispatcher._guard_abandoned_send
    interpret_send_result = AlertDispatcher._interpret_send_result
    record_channel_outcome = AlertDispatcher._record_channel_outcome
    record_failure = AlertDispatcher._record_failure
    record_success = AlertDispatcher._record_success
    release_claim = AlertDispatcher._release_claim
    renew_claim = AlertDispatcher._renew_claim
    should_attempt = AlertDispatcher._should_attempt
    suppression_before_send = AlertDispatcher._suppression_before_send
    compute_disposition = staticmethod(AlertDispatcher._compute_disposition)
    extract_wallet_market = staticmethod(AlertDispatcher._extract_wallet_market)
    consume_send_result = staticmethod(AlertDispatcher._consume_send_result)
    aggregate_results = staticmethod(AlertDispatcher._aggregate_results)

    @property
    def circuit_state(self) -> dict[str, CircuitBreakerState]:
        return self._circuit_state

    @property
    def abandoned_guards(self) -> set[asyncio.Task[None]]:
        return self._abandoned_guards


@pytest.mark.parametrize(
    ("name", "expected"),
    [("failure_threshold", 5), ("recovery_timeout_seconds", 60), ("half_open_max_attempts", 3)],
)
def test_circuit_defaults(name: str, expected: int) -> None:
    # Arrange
    dispatcher = InspectableDispatcher([])

    # Act
    actual = getattr(dispatcher, name)

    # Assert
    assert actual == expected


def test_send_deadline_rejection_explains_claim_lifetime() -> None:
    # Arrange
    deadline = 10

    # Act
    with pytest.raises(ValueError) as error:
        InspectableDispatcher([], send_deadline_seconds=deadline, claim_ttl_seconds=deadline)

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
    disposition = InspectableDispatcher.compute_disposition(statuses)

    # Assert
    assert disposition == InspectableDispatcher.compute_disposition(reversed_statuses)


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
    dispatcher = InspectableDispatcher([FakeAlertChannel("first"), FakeAlertChannel("second")])

    # Act
    result = dispatcher.create_dry_run_result()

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
    dispatcher = InspectableDispatcher([FakeAlertChannel("alerts")])
    dispatcher.circuit_state["alerts"] = CircuitBreakerState(4, datetime.now(UTC), True, 2)

    # Act
    dispatcher.record_success("alerts")

    # Assert
    assert getattr(dispatcher.circuit_state["alerts"], field) == expected


@pytest.mark.parametrize(
    ("elapsed", "attempts", "expected"),
    [(30, 0, False), (120, 2, True), (120, 3, False)],
)
def test_open_circuit_requires_recovery_time_and_available_attempt(
    elapsed: int, attempts: int, expected: bool
) -> None:
    # Arrange
    dispatcher = InspectableDispatcher([FakeAlertChannel("alerts")])
    dispatcher.circuit_state["alerts"] = CircuitBreakerState(
        5, datetime.now(UTC) - timedelta(seconds=elapsed), True, attempts
    )

    # Act
    result = dispatcher.should_attempt("alerts")

    # Assert
    assert result is expected


def test_circuit_allows_attempt_at_recovery_boundary(monkeypatch: pytest.MonkeyPatch) -> None:
    # Arrange
    now = datetime(2026, 1, 1, tzinfo=UTC)

    class FixedClock(datetime):
        @classmethod
        def now(cls, tz: tzinfo | None = None) -> Self:
            return cls.fromtimestamp(now.timestamp(), tz)

    monkeypatch.setattr(dispatcher_module, "datetime", FixedClock)
    dispatcher = InspectableDispatcher([FakeAlertChannel("alerts")])
    dispatcher.circuit_state["alerts"] = CircuitBreakerState(
        5, now - timedelta(seconds=60), True, 0
    )

    # Act
    result = dispatcher.should_attempt("alerts")

    # Assert
    assert result is True


def test_half_open_attempt_log_identifies_attempt(caplog: pytest.LogCaptureFixture) -> None:
    # Arrange
    dispatcher = InspectableDispatcher([FakeAlertChannel("alerts")])
    dispatcher.circuit_state["alerts"] = CircuitBreakerState(
        5, datetime.now(UTC) - timedelta(seconds=120), True, 1
    )
    caplog.set_level(logging.INFO, logger=dispatcher_module.__name__)

    # Act
    dispatcher.should_attempt("alerts")

    # Assert
    assert "Circuit half-open for alerts, attempt 2" in caplog.messages


def test_success_logs_circuit_closure(caplog: pytest.LogCaptureFixture) -> None:
    # Arrange
    dispatcher = InspectableDispatcher([FakeAlertChannel("alerts")])
    caplog.set_level(logging.DEBUG, logger=dispatcher_module.__name__)

    # Act
    dispatcher.record_success("alerts")

    # Assert
    assert "Circuit closed for alerts" in caplog.messages


@given(wallet=st.one_of(st.none(), st.text()), market=st.one_of(st.none(), st.text()))
def test_missing_assessment_uses_explicit_identity(wallet: str | None, market: str | None) -> None:
    # Arrange
    expected = (wallet or "", market or "")

    # Act
    identity = InspectableDispatcher.extract_wallet_market(wallet, market, None)

    # Assert
    assert identity == expected


def test_half_open_failure_increments_attempt_count() -> None:
    # Arrange
    dispatcher = InspectableDispatcher([FakeAlertChannel("alerts")])
    dispatcher.circuit_state["alerts"] = CircuitBreakerState(5, datetime.now(UTC), True, 1)

    # Act
    dispatcher.record_failure("alerts")

    # Assert
    assert dispatcher.circuit_state["alerts"].half_open_attempts == 2


def test_threshold_failure_logs_circuit_open(caplog: pytest.LogCaptureFixture) -> None:
    # Arrange
    dispatcher = InspectableDispatcher([FakeAlertChannel("alerts")], failure_threshold=2)
    dispatcher.circuit_state["alerts"] = CircuitBreakerState(failure_count=1)
    caplog.set_level(logging.WARNING, logger=dispatcher_module.__name__)

    # Act
    dispatcher.record_failure("alerts")

    # Assert
    assert "Circuit opened for alerts after 2 failures" in caplog.messages


@pytest.mark.asyncio
@pytest.mark.parametrize(("wallet", "market"), [("", "market"), ("wallet", "")])
async def test_missing_identity_does_not_claim(wallet: str, market: str) -> None:
    # Arrange
    history = AlertHistory(DelegatingRedis(FakeAsyncRedis()))
    dispatcher = InspectableDispatcher([], history=history)

    # Act
    result = await dispatcher.claim_channel("alerts", wallet, market)

    # Assert
    assert result == ("unverified", None)


@pytest.mark.asyncio
async def test_claim_uses_configured_ttl() -> None:
    # Arrange
    backend = FakeAsyncRedis()
    history = AlertHistory(DelegatingRedis(backend))
    dispatcher = InspectableDispatcher([], history=history, claim_ttl_seconds=90)

    # Act
    await dispatcher.claim_channel("alerts", "wallet", "market")

    # Assert
    assert await backend.ttl(history.get_channel_ambiguous_key("alerts", "wallet", "market")) == 90


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("wallet", "market", "expected"),
    [("wallet", "market", "duplicate"), ("other", "market", None), ("wallet", "other", None)],
)
async def test_suppression_uses_the_delivery_identity(
    wallet: str, market: str, expected: str | None
) -> None:
    # Arrange
    history = AlertHistory(DelegatingRedis(FakeAsyncRedis()))
    await history.record_channel_delivery("alerts", "wallet", "market")
    dispatcher = InspectableDispatcher([], history=history)

    # Act
    result = await dispatcher.check_channel_suppression("alerts", wallet, market)

    # Assert
    assert result == expected


class UnavailableReadsRedis(DelegatingRedis):
    """Simulate a Redis read outage at the suppression boundary."""

    async def exists(self, *names: str) -> object:
        _ = names
        raise ConnectionError("read unavailable")


@pytest.mark.asyncio
@pytest.mark.parametrize(("wallet", "market"), [("", "market"), ("wallet", "")])
async def test_missing_identity_skips_suppression_read(
    wallet: str, market: str, caplog: pytest.LogCaptureFixture
) -> None:
    # Arrange
    history = AlertHistory(UnavailableReadsRedis(FakeAsyncRedis()))
    dispatcher = InspectableDispatcher([], history=history)
    caplog.set_level(logging.WARNING, logger=dispatcher_module.__name__)

    # Act
    await dispatcher.check_channel_suppression("alerts", wallet, market)

    # Assert
    assert caplog.messages == []


@pytest.mark.asyncio
async def test_suppression_failure_logs_delivery_risk(caplog: pytest.LogCaptureFixture) -> None:
    # Arrange
    history = AlertHistory(UnavailableReadsRedis(FakeAsyncRedis()))
    dispatcher = InspectableDispatcher([], history=history)
    caplog.set_level(logging.WARNING, logger=dispatcher_module.__name__)

    # Act
    await dispatcher.check_channel_suppression("alerts", "wallet", "market")

    # Assert
    assert caplog.messages == [
        "Deduplication check unavailable for alerts (read unavailable); attempting delivery,"
        " a duplicate is possible"
    ]


class UnavailableClaimsRedis(DelegatingRedis):
    """Simulate a Redis write outage at the claim boundary."""

    async def set(
        self, name: str, value: str, *, ex: int | None = None, nx: bool = False
    ) -> object:
        _ = name, value, ex, nx
        raise ConnectionError("write unavailable")


@pytest.mark.asyncio
async def test_claim_failure_logs_delivery_risk(caplog: pytest.LogCaptureFixture) -> None:
    # Arrange
    history = AlertHistory(UnavailableClaimsRedis(FakeAsyncRedis()))
    dispatcher = InspectableDispatcher([], history=history)
    caplog.set_level(logging.WARNING, logger=dispatcher_module.__name__)

    # Act
    await dispatcher.claim_channel("alerts", "wallet", "market")

    # Assert
    assert caplog.messages == [
        "Delivery claim unavailable for alerts (write unavailable); attempting delivery,"
        " a duplicate is possible"
    ]


class UnavailableTransactionsRedis(DelegatingRedis):
    """Simulate a Redis transaction outage during a claim release."""

    def pipeline(self, transaction: bool = True) -> DelegatingPipeline:
        _ = transaction
        raise ConnectionError("transaction unavailable")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("wallet", "market", "token"),
    [("", "market", "owner"), ("wallet", "", "owner"), ("wallet", "market", None)],
)
async def test_incomplete_claim_identity_skips_release(
    wallet: str, market: str, token: str | None, caplog: pytest.LogCaptureFixture
) -> None:
    # Arrange
    history = AlertHistory(UnavailableTransactionsRedis(FakeAsyncRedis()))
    dispatcher = InspectableDispatcher([], history=history)
    caplog.set_level(logging.WARNING, logger=dispatcher_module.__name__)

    # Act
    await dispatcher.release_claim("alerts", wallet, market, token)

    # Assert
    assert caplog.messages == []


@pytest.mark.asyncio
async def test_release_failure_logs_lease_bound(caplog: pytest.LogCaptureFixture) -> None:
    # Arrange
    history = AlertHistory(UnavailableTransactionsRedis(FakeAsyncRedis()))
    dispatcher = InspectableDispatcher([], history=history, claim_ttl_seconds=90)
    caplog.set_level(logging.WARNING, logger=dispatcher_module.__name__)

    # Act
    await dispatcher.release_claim("alerts", "wallet", "market", "owner")

    # Assert
    assert caplog.messages == [
        "Failed to release delivery claim for alerts (transaction unavailable); retry may stay"
        " suppressed for up to 90s"
    ]


@pytest.mark.asyncio
async def test_release_lost_claim_logs_owner_change(caplog: pytest.LogCaptureFixture) -> None:
    # Arrange
    history = AlertHistory(DelegatingRedis(FakeAsyncRedis()))
    dispatcher = InspectableDispatcher([], history=history)
    caplog.set_level(logging.WARNING, logger=dispatcher_module.__name__)

    # Act
    await dispatcher.release_claim("alerts", "wallet", "market", "owner")

    # Assert
    assert caplog.messages == [
        "Delivery claim for alerts expired or changed owner before release;"
        " leaving the current claim untouched"
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize(("wallet", "market"), [("", "market"), ("wallet", "")])
async def test_incomplete_identity_skips_outcome_write(
    wallet: str, market: str, caplog: pytest.LogCaptureFixture
) -> None:
    # Arrange
    history = AlertHistory(UnavailableClaimsRedis(FakeAsyncRedis()))
    dispatcher = InspectableDispatcher([], history=history)
    caplog.set_level(logging.WARNING, logger=dispatcher_module.__name__)

    # Act
    await dispatcher.record_channel_outcome("alerts", "delivered", wallet, market, None)

    # Assert
    assert caplog.messages == []


@pytest.mark.asyncio
async def test_outcome_failure_logs_duplicate_risk(caplog: pytest.LogCaptureFixture) -> None:
    # Arrange
    history = AlertHistory(UnavailableClaimsRedis(FakeAsyncRedis()))
    dispatcher = InspectableDispatcher([], history=history)
    caplog.set_level(logging.WARNING, logger=dispatcher_module.__name__)

    # Act
    await dispatcher.record_channel_outcome("alerts", "delivered", "wallet", "market", None)

    # Assert
    assert caplog.messages == [
        "Failed to record delivered outcome for alerts (write unavailable);"
        " a later duplicate delivery is possible"
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("wallet", "market", "token"),
    [("", "market", "owner"), ("wallet", "", "owner"), ("wallet", "market", None)],
)
async def test_incomplete_claim_identity_skips_renewal(
    wallet: str, market: str, token: str | None, caplog: pytest.LogCaptureFixture
) -> None:
    # Arrange
    history = AlertHistory(UnavailableTransactionsRedis(FakeAsyncRedis()))
    dispatcher = InspectableDispatcher([], history=history)
    caplog.set_level(logging.WARNING, logger=dispatcher_module.__name__)

    # Act
    await dispatcher.renew_claim("alerts", wallet, market, token)

    # Assert
    assert caplog.messages == []


@pytest.mark.asyncio
async def test_renewal_failure_logs_reason(caplog: pytest.LogCaptureFixture) -> None:
    # Arrange
    history = AlertHistory(UnavailableTransactionsRedis(FakeAsyncRedis()))
    dispatcher = InspectableDispatcher([], history=history)
    caplog.set_level(logging.WARNING, logger=dispatcher_module.__name__)

    # Act
    await dispatcher.renew_claim("alerts", "wallet", "market", "owner")

    # Assert
    assert caplog.messages == [
        "Failed to renew delivery claim for alerts (transaction unavailable)"
    ]


@pytest.mark.asyncio
async def test_renewal_lost_claim_logs_duplicate_risk(caplog: pytest.LogCaptureFixture) -> None:
    # Arrange
    history = AlertHistory(DelegatingRedis(FakeAsyncRedis()))
    dispatcher = InspectableDispatcher([], history=history)
    caplog.set_level(logging.WARNING, logger=dispatcher_module.__name__)

    # Act
    await dispatcher.renew_claim("alerts", "wallet", "market", "owner")

    # Assert
    assert caplog.messages == [
        "Delivery claim for alerts changed owner while its send was still running;"
        " a duplicate delivery is possible"
    ]


@pytest.mark.asyncio
async def test_renewal_uses_configured_ttl() -> None:
    # Arrange
    backend = FakeAsyncRedis()
    history = AlertHistory(DelegatingRedis(backend))
    key = history.get_channel_ambiguous_key("alerts", "wallet", "market")
    await backend.set(key, "owner", ex=20)
    dispatcher = InspectableDispatcher([], history=history, claim_ttl_seconds=90)

    # Act
    await dispatcher.renew_claim("alerts", "wallet", "market", "owner")

    # Assert
    assert await backend.ttl(key) == 90


@pytest.mark.asyncio
async def test_ambiguous_outcome_uses_configured_ttl() -> None:
    # Arrange
    backend = FakeAsyncRedis()
    history = AlertHistory(DelegatingRedis(backend))
    dispatcher = InspectableDispatcher([], history=history, claim_ttl_seconds=90)

    # Act
    await dispatcher.record_channel_outcome("alerts", "ambiguous", "wallet", "market", None)

    # Assert
    assert await backend.ttl(history.get_channel_ambiguous_key("alerts", "wallet", "market")) == 90


async def _timed_out_send() -> bool:
    raise TimeoutError("delivery timed out")


async def _failed_send() -> bool:
    raise ConnectionError("connection lost")


@pytest.mark.asyncio
async def test_timeout_interpretation_is_not_success() -> None:
    # Arrange
    dispatcher = InspectableDispatcher([FakeAlertChannel("alerts")])
    task = asyncio.create_task(_timed_out_send())
    await asyncio.wait({task})

    # Act
    result = dispatcher.interpret_send_result("alerts", task)

    # Assert
    assert result == (False, "ambiguous")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("timeout", "expected"),
    [
        (
            True,
            "Delivery to alerts timed out with an ambiguous outcome; suppressing retry for the"
            " ambiguity window, after which a duplicate delivery is possible",
        ),
        (False, "Error sending to alerts: connection lost"),
    ],
)
async def test_send_failure_logs_details(
    timeout: bool, expected: str, caplog: pytest.LogCaptureFixture
) -> None:
    # Arrange
    dispatcher = InspectableDispatcher([FakeAlertChannel("alerts")])
    task = asyncio.create_task(_timed_out_send() if timeout else _failed_send())
    await asyncio.wait({task})
    caplog.set_level(logging.WARNING, logger=dispatcher_module.__name__)

    # Act
    dispatcher.interpret_send_result("alerts", task)

    # Assert
    assert caplog.messages == [expected]


def test_circuit_status_reports_last_failure_time() -> None:
    # Arrange
    failure_time = datetime(2026, 1, 1, tzinfo=UTC)
    dispatcher = InspectableDispatcher([FakeAlertChannel("alerts")])
    dispatcher.circuit_state["alerts"].last_failure_time = failure_time

    # Act
    status = dispatcher.get_circuit_status()

    # Assert
    assert status["alerts"]["last_failure"] == failure_time.isoformat()


def test_reset_circuit_logs_channel(caplog: pytest.LogCaptureFixture) -> None:
    # Arrange
    dispatcher = InspectableDispatcher([FakeAlertChannel("alerts")])
    caplog.set_level(logging.INFO, logger=dispatcher_module.__name__)

    # Act
    dispatcher.reset_circuit("alerts")

    # Assert
    assert caplog.messages == ["Circuit reset for alerts"]


@pytest.mark.asyncio
async def test_batch_delivers_each_original_alert() -> None:
    # Arrange
    alerts = [
        FormattedAlert(
            title=title, body="body", discord_embed={}, telegram_markdown="", plain_text=""
        )
        for title in ("first", "second")
    ]
    channel = FakeAlertChannel("alerts")
    dispatcher = InspectableDispatcher([channel])

    # Act
    await dispatcher.dispatch_batch(alerts)

    # Assert
    assert channel.deliveries == alerts


@pytest.mark.asyncio
async def test_join_consumes_guard_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    # Arrange
    dispatcher = InspectableDispatcher([])

    async def failed_guard() -> None:
        await _failed_send()

    guard = asyncio.create_task(failed_guard())
    dispatcher.abandoned_guards.add(guard)
    guard.add_done_callback(dispatcher.abandoned_guards.discard)
    original_gather = asyncio.gather

    def gather_guards(*tasks: asyncio.Task[None], return_exceptions: bool) -> object:
        if not tasks:
            raise RuntimeError("join did not wait for its guards")
        return original_gather(*tasks, return_exceptions=return_exceptions)

    monkeypatch.setattr(asyncio, "gather", gather_guards)

    # Act
    await dispatcher.join_abandoned_sends()

    # Assert
    assert guard.done()


@pytest.mark.asyncio
async def test_finished_abandoned_guard_is_removed() -> None:
    # Arrange
    dispatcher = InspectableDispatcher([FakeAlertChannel("alerts")])
    task = asyncio.create_task(asyncio.sleep(100, result=True))

    # Act
    dispatcher.abandon_send("alerts", task, "wallet", "market", None)
    await asyncio.gather(*dispatcher.abandoned_guards)
    await asyncio.sleep(0)

    # Assert
    assert dispatcher.abandoned_send_count == 0


@pytest.mark.asyncio
async def test_abandoned_send_logs_deadline(caplog: pytest.LogCaptureFixture) -> None:
    # Arrange
    dispatcher = InspectableDispatcher([FakeAlertChannel("alerts")], send_deadline_seconds=2)
    task = asyncio.create_task(asyncio.sleep(100, result=True))
    caplog.set_level(logging.WARNING, logger=dispatcher_module.__name__)

    # Act
    dispatcher.abandon_send("alerts", task, "wallet", "market", None)
    await dispatcher.join_abandoned_sends()

    # Assert
    assert caplog.messages == [
        "Send to alerts exceeded the 2.0s deadline and resists cancellation; classifying it"
        " ambiguous and guarding its delivery claim until it terminates"
    ]


def _formatted_alert() -> FormattedAlert:
    return FormattedAlert(
        title="alert", body="body", discord_embed={}, telegram_markdown="", plain_text=""
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("observe_log", [False, True])
async def test_open_circuit_skips_send(observe_log: bool, caplog: pytest.LogCaptureFixture) -> None:
    # Arrange
    channel = FakeAlertChannel("alerts")
    dispatcher = InspectableDispatcher([channel])
    dispatcher.circuit_state["alerts"].is_open = True
    caplog.set_level(logging.DEBUG, logger=dispatcher_module.__name__)

    # Act
    result = await dispatcher.execute_channel_send(channel, _formatted_alert(), "", "", None)

    # Assert
    assert (caplog.messages if observe_log else result) == (
        ["Skipping alerts - circuit open"] if observe_log else (False, "circuit_open", False)
    )


@pytest.mark.asyncio
async def test_abandoned_failure_log_names_exception(caplog: pytest.LogCaptureFixture) -> None:
    # Arrange
    task = asyncio.create_task(_failed_send())
    await asyncio.wait({task})
    caplog.set_level(logging.DEBUG, logger=dispatcher_module.__name__)

    # Act
    InspectableDispatcher.consume_send_result("alerts", task)

    # Assert
    assert caplog.messages == ["Abandoned send to alerts terminated with ConnectionError"]


@pytest.mark.asyncio
async def test_suppression_before_send_uses_channel() -> None:
    # Arrange
    history = AlertHistory(DelegatingRedis(FakeAsyncRedis()))
    await history.record_channel_delivery("alerts", "wallet", "market")
    dispatcher = InspectableDispatcher([], history=history)

    # Act
    result = await dispatcher.suppression_before_send("alerts", "wallet", "market")

    # Assert
    assert result == ("duplicate", None)


def test_aggregate_counts_each_failed_channel() -> None:
    # Arrange
    results = [("first", False, "failed"), ("second", False, "ambiguous")]

    # Act
    _, _, _, failure_count = InspectableDispatcher.aggregate_results(results)

    # Assert
    assert failure_count == 2


@pytest.mark.asyncio
async def test_no_channels_logs_dispatch_warning(caplog: pytest.LogCaptureFixture) -> None:
    # Arrange
    dispatcher = InspectableDispatcher([])
    caplog.set_level(logging.WARNING, logger=dispatcher_module.__name__)

    # Act
    await dispatcher.dispatch(_formatted_alert())

    # Assert
    assert caplog.messages == ["No channels configured for dispatch"]


@pytest.mark.asyncio
async def test_dispatch_logs_disposition_and_counts(caplog: pytest.LogCaptureFixture) -> None:
    # Arrange
    dispatcher = InspectableDispatcher([FakeAlertChannel("alerts")])
    caplog.set_level(logging.INFO, logger=dispatcher_module.__name__)

    # Act
    await dispatcher.dispatch(_formatted_alert())

    # Assert
    assert caplog.messages == ["Dispatch complete: delivered (1/1 succeeded)"]


@pytest.mark.asyncio
async def test_live_dispatch_result_is_not_dry_run() -> None:
    # Arrange
    dispatcher = InspectableDispatcher([FakeAlertChannel("alerts")])

    # Act
    result = await dispatcher.dispatch(_formatted_alert())

    # Assert
    assert result.dry_run is False


@pytest.mark.asyncio
async def test_abandoned_guard_renews_on_quarter_ttl(monkeypatch: pytest.MonkeyPatch) -> None:
    # Arrange
    dispatcher = InspectableDispatcher([], claim_ttl_seconds=90)
    task = asyncio.create_task(asyncio.sleep(0, result=True))
    await asyncio.wait({task})
    original_wait = asyncio.wait
    intervals: list[float | None] = []

    async def record_wait(
        tasks: set[asyncio.Task[bool]], *, timeout: float | None = None
    ) -> tuple[set[asyncio.Task[bool]], set[asyncio.Task[bool]]]:
        if intervals:
            raise RuntimeError("completed send was waited on again")
        intervals.append(timeout)
        return await original_wait(tasks, timeout=timeout)

    monkeypatch.setattr(asyncio, "wait", record_wait)

    # Act
    await dispatcher.guard_abandoned_send("alerts", task, "wallet", "market", None)

    # Assert
    assert intervals == [22.5]
