"""Characterization tests for the channels' rate-limit wait and retry backoff.

These tests pin the delivery-pacing behaviour both channel implementations
express today — the sliding one-minute send window and the exponential backoff
between retries — for BOTH call sites, so the knowledge can move to its single
home without any timing change. Transport-failure redaction is already pinned
behaviourally for both channels by ``TestChannelErrorRedaction`` in
``tests/alerter/test_dispatcher.py``.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator

import httpx
import pytest

from polymarket_insider_tracker.alerter.channels.discord import DiscordChannel
from polymarket_insider_tracker.alerter.channels.pacing import RateLimitWindow
from polymarket_insider_tracker.alerter.channels.telegram import TelegramChannel
from polymarket_insider_tracker.alerter.models import FormattedAlert
from tests.fakes.alerts import FakeWebhookServer, discord_webhook, telegram_bot_api

DISCORD_WEBHOOK_URL = "https://discord.com/api/webhooks/123/abc"


class _PacingClock:
    """A controllable stand-in for the running loop's ``time()``.

    The channels read elapsed time only through
    ``asyncio.get_event_loop().time()``, which inside the test coroutine is the
    running loop itself, so the ``pacing_clock`` fixture swaps that one method
    for this clock and a test advances the sliding window without sleeping.
    """

    def __init__(self) -> None:
        self._now = 1000.0

    def time(self) -> float:
        return self._now

    def advance(self, seconds: float) -> None:
        self._now += seconds


class ChannelHarness:
    """Builds one real channel with its matching fake server for a pacing test."""

    def __init__(self, kind: str) -> None:
        self._kind = kind

    def prepared(
        self,
        monkeypatch: pytest.MonkeyPatch,
        *,
        rate_limit_per_minute: int,
        max_retries: int,
        retry_delay: float,
        network_error: Exception | None = None,
    ) -> tuple[DiscordChannel | TelegramChannel, FakeWebhookServer]:
        """The channel with the given pacing settings, routed through its fake server."""
        if self._kind == "discord":
            channel: DiscordChannel | TelegramChannel = DiscordChannel(
                webhook_url=DISCORD_WEBHOOK_URL,
                rate_limit_per_minute=rate_limit_per_minute,
                max_retries=max_retries,
                retry_delay=retry_delay,
            )
            server = discord_webhook(network_error=network_error)
        else:
            channel = TelegramChannel(
                "test-bot-token",
                "chat-1",
                rate_limit_per_minute=rate_limit_per_minute,
                max_retries=max_retries,
                retry_delay=retry_delay,
            )
            server = telegram_bot_api(network_error=network_error)
        monkeypatch.setattr(httpx, "AsyncClient", server.client_factory(httpx.AsyncClient))
        return channel, server


@pytest.fixture
async def pacing_clock(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[_PacingClock]:
    """Route the channels' elapsed-time reads through a controllable clock."""
    clock = _PacingClock()
    monkeypatch.setattr(asyncio.get_running_loop(), "time", clock.time)
    yield clock


@pytest.fixture
def recorded_sleeps(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    """Collect every ``asyncio.sleep`` delay without actually sleeping."""
    sleeps: list[float] = []

    async def record(delay: float) -> None:
        sleeps.append(delay)

    monkeypatch.setattr(asyncio, "sleep", record)
    return sleeps


@pytest.fixture
def pacing_alert() -> FormattedAlert:
    """A minimal formatted alert; pacing tests never inspect its content."""
    return FormattedAlert(
        title="Pacing probe",
        body="Pacing body",
        discord_embed={"title": "Pacing probe"},
        telegram_markdown="*Pacing probe*",
        plain_text="PACING PROBE",
        links={"market": "https://polymarket.com/pacing-probe"},
    )


class TestRateLimitWindow:
    """The local sliding window paces each channel's sends before any request."""

    @pytest.mark.usefixtures("recorded_sleeps")
    @pytest.mark.asyncio
    @pytest.mark.parametrize("kind", ["discord", "telegram"])
    @pytest.mark.parametrize("send_index", [0, 1, 2])
    async def test_full_window_send_succeeds(
        self,
        kind: str,
        send_index: int,
        pacing_alert: FormattedAlert,
        pacing_clock: _PacingClock,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        channel, server = ChannelHarness(kind).prepared(
            monkeypatch, rate_limit_per_minute=2, max_retries=1, retry_delay=0.0
        )

        results = [await channel.send(pacing_alert)]
        pacing_clock.advance(50.0)
        results.append(await channel.send(pacing_alert))
        pacing_clock.advance(5.0)
        results.append(await channel.send(pacing_alert))

        assert results[send_index] is True

    @pytest.mark.asyncio
    @pytest.mark.parametrize("kind", ["discord", "telegram"])
    async def test_full_window_sleep(
        self,
        kind: str,
        pacing_alert: FormattedAlert,
        pacing_clock: _PacingClock,
        recorded_sleeps: list[float],
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        channel, server = ChannelHarness(kind).prepared(
            monkeypatch, rate_limit_per_minute=2, max_retries=1, retry_delay=0.0
        )

        results = [await channel.send(pacing_alert)]
        pacing_clock.advance(50.0)
        results.append(await channel.send(pacing_alert))
        pacing_clock.advance(5.0)
        results.append(await channel.send(pacing_alert))

        assert recorded_sleeps == [5.0]

    @pytest.mark.usefixtures("recorded_sleeps")
    @pytest.mark.asyncio
    @pytest.mark.parametrize("kind", ["discord", "telegram"])
    async def test_full_window_request_count(
        self,
        kind: str,
        pacing_alert: FormattedAlert,
        pacing_clock: _PacingClock,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        channel, server = ChannelHarness(kind).prepared(
            monkeypatch, rate_limit_per_minute=2, max_retries=1, retry_delay=0.0
        )

        results = [await channel.send(pacing_alert)]
        pacing_clock.advance(50.0)
        results.append(await channel.send(pacing_alert))
        pacing_clock.advance(5.0)
        results.append(await channel.send(pacing_alert))

        assert len(server.requests) == 3

    @pytest.mark.usefixtures("recorded_sleeps")
    @pytest.mark.asyncio
    @pytest.mark.parametrize("kind", ["discord", "telegram"])
    @pytest.mark.parametrize("send_index", [0, 1, 2])
    async def test_expired_window_send_succeeds(
        self,
        kind: str,
        send_index: int,
        pacing_alert: FormattedAlert,
        pacing_clock: _PacingClock,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        channel, server = ChannelHarness(kind).prepared(
            monkeypatch, rate_limit_per_minute=2, max_retries=1, retry_delay=0.0
        )

        results = [await channel.send(pacing_alert)]
        pacing_clock.advance(30.0)
        results.append(await channel.send(pacing_alert))
        pacing_clock.advance(31.0)
        results.append(await channel.send(pacing_alert))

        assert results[send_index] is True

    @pytest.mark.asyncio
    @pytest.mark.parametrize("kind", ["discord", "telegram"])
    async def test_expired_window_sleep(
        self,
        kind: str,
        pacing_alert: FormattedAlert,
        pacing_clock: _PacingClock,
        recorded_sleeps: list[float],
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        channel, server = ChannelHarness(kind).prepared(
            monkeypatch, rate_limit_per_minute=2, max_retries=1, retry_delay=0.0
        )

        results = [await channel.send(pacing_alert)]
        pacing_clock.advance(30.0)
        results.append(await channel.send(pacing_alert))
        pacing_clock.advance(31.0)
        results.append(await channel.send(pacing_alert))

        assert recorded_sleeps == []

    @pytest.mark.usefixtures("recorded_sleeps")
    @pytest.mark.asyncio
    @pytest.mark.parametrize("kind", ["discord", "telegram"])
    async def test_expired_window_request_count(
        self,
        kind: str,
        pacing_alert: FormattedAlert,
        pacing_clock: _PacingClock,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        channel, server = ChannelHarness(kind).prepared(
            monkeypatch, rate_limit_per_minute=2, max_retries=1, retry_delay=0.0
        )

        results = [await channel.send(pacing_alert)]
        pacing_clock.advance(30.0)
        results.append(await channel.send(pacing_alert))
        pacing_clock.advance(31.0)
        results.append(await channel.send(pacing_alert))

        assert len(server.requests) == 3

    @pytest.mark.asyncio
    @pytest.mark.parametrize("age", [60.0, 60.5])
    async def test_request_at_or_past_one_minute_is_forgotten(
        self,
        age: float,
        pacing_clock: _PacingClock,
        recorded_sleeps: list[float],
    ) -> None:
        """A request exactly one minute old (or older) no longer fills the window."""
        window = RateLimitWindow(limit_per_minute=1, label="probe")

        await window.wait_for_slot()
        pacing_clock.advance(age)
        await window.wait_for_slot()

        assert recorded_sleeps == []

    @pytest.mark.usefixtures("recorded_sleeps")
    @pytest.mark.asyncio
    async def test_rate_limit_log_names_the_channel_and_the_wait(
        self,
        pacing_clock: _PacingClock,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """The debug line carries the channel label and the two-decimal wait."""
        window = RateLimitWindow(limit_per_minute=1, label="probe")
        caplog.set_level(logging.DEBUG, logger="polymarket_insider_tracker.alerter.channels.pacing")

        await window.wait_for_slot()
        pacing_clock.advance(10.0)
        await window.wait_for_slot()

        assert [r.getMessage() for r in caplog.records] == ["probe rate limit hit, waiting 50.00s"]

    @pytest.mark.asyncio
    async def test_rate_limit_log_scenario_waits_fifty_seconds(
        self,
        pacing_clock: _PacingClock,
        recorded_sleeps: list[float],
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """The debug line carries the channel label and the two-decimal wait."""
        window = RateLimitWindow(limit_per_minute=1, label="probe")
        caplog.set_level(logging.DEBUG, logger="polymarket_insider_tracker.alerter.channels.pacing")

        await window.wait_for_slot()
        pacing_clock.advance(10.0)
        await window.wait_for_slot()

        assert recorded_sleeps == [50.0]


class TestRetryBackoff:
    """The backoff between attempts doubles the base delay and never sleeps
    after the final permitted attempt."""

    @pytest.mark.usefixtures("recorded_sleeps")
    @pytest.mark.asyncio
    @pytest.mark.parametrize("kind", ["discord", "telegram"])
    async def test_backoff_fails(
        self,
        kind: str,
        pacing_alert: FormattedAlert,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        channel, server = ChannelHarness(kind).prepared(
            monkeypatch,
            rate_limit_per_minute=30,
            max_retries=3,
            retry_delay=0.5,
            network_error=httpx.ConnectError("connect failed"),
        )

        result = await channel.send(pacing_alert)

        assert result is False

    @pytest.mark.asyncio
    @pytest.mark.parametrize("kind", ["discord", "telegram"])
    async def test_backoff_sleeps(
        self,
        kind: str,
        pacing_alert: FormattedAlert,
        recorded_sleeps: list[float],
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        channel, server = ChannelHarness(kind).prepared(
            monkeypatch,
            rate_limit_per_minute=30,
            max_retries=3,
            retry_delay=0.5,
            network_error=httpx.ConnectError("connect failed"),
        )

        await channel.send(pacing_alert)

        assert recorded_sleeps == [0.5, 1.0]

    @pytest.mark.usefixtures("recorded_sleeps")
    @pytest.mark.asyncio
    @pytest.mark.parametrize("kind", ["discord", "telegram"])
    async def test_backoff_request_count(
        self,
        kind: str,
        pacing_alert: FormattedAlert,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        channel, server = ChannelHarness(kind).prepared(
            monkeypatch,
            rate_limit_per_minute=30,
            max_retries=3,
            retry_delay=0.5,
            network_error=httpx.ConnectError("connect failed"),
        )

        await channel.send(pacing_alert)

        assert len(server.requests) == 3

    @pytest.mark.usefixtures("recorded_sleeps")
    @pytest.mark.asyncio
    @pytest.mark.parametrize("kind", ["discord", "telegram"])
    async def test_single_attempt_fails(
        self,
        kind: str,
        pacing_alert: FormattedAlert,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        channel, server = ChannelHarness(kind).prepared(
            monkeypatch,
            rate_limit_per_minute=30,
            max_retries=1,
            retry_delay=0.5,
            network_error=httpx.ConnectError("connect failed"),
        )

        result = await channel.send(pacing_alert)

        assert result is False

    @pytest.mark.asyncio
    @pytest.mark.parametrize("kind", ["discord", "telegram"])
    async def test_single_attempt_sleeps(
        self,
        kind: str,
        pacing_alert: FormattedAlert,
        recorded_sleeps: list[float],
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        channel, server = ChannelHarness(kind).prepared(
            monkeypatch,
            rate_limit_per_minute=30,
            max_retries=1,
            retry_delay=0.5,
            network_error=httpx.ConnectError("connect failed"),
        )

        await channel.send(pacing_alert)

        assert recorded_sleeps == []

    @pytest.mark.usefixtures("recorded_sleeps")
    @pytest.mark.asyncio
    @pytest.mark.parametrize("kind", ["discord", "telegram"])
    async def test_single_attempt_request_count(
        self,
        kind: str,
        pacing_alert: FormattedAlert,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        channel, server = ChannelHarness(kind).prepared(
            monkeypatch,
            rate_limit_per_minute=30,
            max_retries=1,
            retry_delay=0.5,
            network_error=httpx.ConnectError("connect failed"),
        )

        await channel.send(pacing_alert)

        assert len(server.requests) == 1
