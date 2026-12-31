"""Regression tests for periodic alert-channel circuit recovery and /health reporting (#471)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta, tzinfo
from typing import Self

import pytest
from fakeredis import FakeAsyncRedis
from hypothesis import given
from hypothesis import strategies as st

import polymarket_insider_tracker.alerter.dispatcher as dispatcher_module
from polymarket_insider_tracker.alerter.dispatcher import AlertDispatcher
from polymarket_insider_tracker.alerter.models import FormattedAlert
from polymarket_insider_tracker.ingestor.health import ComponentStatus
from tests.fakes import FakeAlertChannel, FakeEth, make_test_settings, wire_pipeline
from tests.fakes.health_http import served

_START = datetime(2026, 1, 1, tzinfo=UTC)


class _ControlledClock:
    """Mutable UTC clock that patches ``dispatcher.datetime`` for deterministic timing."""

    def __init__(self, start: datetime = _START) -> None:
        self.current = start

    def advance(self, seconds: int) -> None:
        self.current += timedelta(seconds=seconds)

    def install(self, monkeypatch: pytest.MonkeyPatch) -> None:
        clock = self

        class _FrozenDatetime(datetime):
            @classmethod
            def now(cls, tz: tzinfo | None = None) -> Self:
                return cls.fromtimestamp(clock.current.timestamp(), tz)

        monkeypatch.setattr(dispatcher_module, "datetime", _FrozenDatetime)


def _alert() -> FormattedAlert:
    return FormattedAlert(
        title="Test Alert",
        body="Suspicious trade detected",
        discord_embed={"title": "Alert"},
        telegram_markdown="*Alert*",
        plain_text="Alert",
    )


async def _up() -> ComponentStatus:
    return ComponentStatus(status="up", latency_ms=1.0)


async def _exhaust_initial_recovery(
    dispatcher: AlertDispatcher, clock: _ControlledClock, alert: FormattedAlert
) -> None:
    """Open the circuit with 5 failures, then fail all 3 initial half-open attempts."""
    for _ in range(5):
        await dispatcher.dispatch(alert)
    for _ in range(3):
        clock.advance(60)
        await dispatcher.dispatch(alert)


@pytest.mark.asyncio
async def test_repaired_channel_recovers_after_long_outage_past_three_half_open_attempts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Arrange
    clock = _ControlledClock()
    clock.install(monkeypatch)
    channel = FakeAlertChannel("discord", accepting=False)
    dispatcher = AlertDispatcher([channel])
    alert = _alert()

    # Act
    await _exhaust_initial_recovery(dispatcher, clock, alert)
    clock.advance(180)
    still_paused = await dispatcher.dispatch(alert)
    channel.accepting = True
    clock.advance(120)
    recovered = await dispatcher.dispatch(alert)
    circuit = dispatcher.get_circuit_status()["discord"]

    # Assert
    assert (
        still_paused.channel_statuses["discord"],
        recovered.channel_statuses["discord"],
        circuit["is_open"],
        circuit["failure_count"],
        circuit["half_open_attempts"],
    ) == ("circuit_open", "delivered", False, 0, 0)


@pytest.mark.asyncio
async def test_attempts_stay_bounded_during_one_hour_outage(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Arrange
    clock = _ControlledClock()
    clock.install(monkeypatch)
    channel = FakeAlertChannel("discord", accepting=False)
    dispatcher = AlertDispatcher([channel])
    alert = _alert()

    # Act
    for _ in range(5):
        await dispatcher.dispatch(alert)
    for _ in range(120):
        clock.advance(30)
        await dispatcher.dispatch(alert)
    attempts_during_outage = len(channel.deliveries)
    channel.accepting = True
    clock.advance(300)
    recovered = await dispatcher.dispatch(alert)

    # Assert
    assert (attempts_during_outage, recovered.channel_statuses["discord"]) == (19, "delivered")


@given(
    outage_minutes=st.integers(min_value=10, max_value=180),
)
@pytest.mark.asyncio
async def test_outage_of_any_length_stays_bounded_and_recovers(
    outage_minutes: int,
) -> None:
    # Arrange
    clock = _ControlledClock()
    channel = FakeAlertChannel("discord", accepting=False)
    dispatcher = AlertDispatcher([channel])
    alert = _alert()

    # Act
    with pytest.MonkeyPatch.context() as mp:
        clock.install(mp)
        for _ in range(5):
            await dispatcher.dispatch(alert)
        for _ in range(outage_minutes):
            clock.advance(60)
            await dispatcher.dispatch(alert)
        outage_attempts = len(channel.deliveries)
        channel.accepting = True
        clock.advance(300)
        recovered = await dispatcher.dispatch(alert)

    # Assert
    max_expected = 5 + 3 + (outage_minutes // 5)
    assert (outage_attempts <= max_expected, recovered.channel_statuses["discord"]) == (
        True,
        "delivered",
    )


@pytest.mark.parametrize(
    ("recovery_timeout", "extended_timeout", "expected"),
    [(60, None, 300), (60, 180, 180), (60, 30, 60)],
)
def test_extended_recovery_timeout_defaults_and_clamps_to_base_timeout(
    recovery_timeout: int,
    extended_timeout: int | None,
    expected: int,
) -> None:
    # Arrange / Act
    dispatcher = AlertDispatcher(
        [FakeAlertChannel("discord")],
        recovery_timeout_seconds=recovery_timeout,
        extended_recovery_timeout_seconds=extended_timeout,
    )

    # Assert
    assert dispatcher.extended_recovery_timeout_seconds == expected


@pytest.mark.asyncio
async def test_health_reports_open_alert_channel_and_clears_after_recovery(
    fake_redis: FakeAsyncRedis,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Arrange
    clock = _ControlledClock()
    clock.install(monkeypatch)
    channel = FakeAlertChannel("discord", accepting=False)
    pipeline = await wire_pipeline(
        make_test_settings(persist_assessments=False),
        redis=fake_redis,
        eth=FakeEth(),
        channels=[channel],
    )
    assert pipeline.components is not None
    dispatcher = pipeline.components.alert_dispatcher
    monitor = pipeline.health_monitor
    for name in ("database", "redis", "ingestion"):
        monitor.set_component_checker(name, _up)
    alert = _alert()

    # Act
    async with served(monitor) as session:
        before = await (await session.get("/health")).json()
        await _exhaust_initial_recovery(dispatcher, clock, alert)
        during = await (await session.get("/health")).json()
        ready_during = await (await session.get("/ready")).json()
        channel.accepting = True
        clock.advance(300)
        await dispatcher.dispatch(alert)
        after = await (await session.get("/health")).json()

    # Assert
    assert (
        before["status"],
        before.get("alert_channels", {}).get("discord", {}).get("is_open"),
        during["status"],
        during.get("alert_channels", {}).get("discord", {}).get("is_open"),
        during.get("alert_channels", {}).get("discord", {}).get("half_open_attempts"),
        during.get("alert_channels", {}).get("discord", {}).get("next_retry_at") is not None,
        ready_during["ready"],
        after["status"],
        after.get("alert_channels", {}).get("discord", {}).get("is_open"),
    ) == ("healthy", False, "degraded", True, 3, True, True, "healthy", False)
