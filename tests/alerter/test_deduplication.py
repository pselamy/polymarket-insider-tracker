"""Tests for channel-scoped delivery deduplication, dry-run safety, and ambiguity semantics.

Tests cover:
1. FR-009 / G-018: Deduplication evaluated per channel with key pattern alert:dedup:{channel}:{wallet}:{market}
2. FR-010: Confirmed success (HTTP 2xx) writes channel dedup key with configured TTL
3. FR-011 / G-019: Confirmed failure does not write dedup key, leaving channel immediately eligible for retry
4. FR-017 / G-019: Ambiguous timeout writes alert:ambiguous:{channel}:{wallet}:{market} with 60s TTL
5. FR-018 / G-020: Dry-run mode makes zero network calls and writes zero Redis keys
6. SC-003: Dry-run dispatch disposition is 'dry_run'
7. SC-004: Multi-channel partial failure leaves failed channel retryable
8. SC-008: 60-second ambiguity window suppresses double-delivery and allows subsequent attempt
"""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from decimal import Decimal

import httpx
import pytest
from fakeredis import FakeAsyncRedis

from polymarket_insider_tracker.alerter.channels.discord import DiscordChannel
from polymarket_insider_tracker.alerter.dispatcher import AlertDispatcher
from polymarket_insider_tracker.alerter.history import AlertHistory
from polymarket_insider_tracker.alerter.models import FormattedAlert
from polymarket_insider_tracker.detector.models import RiskAssessment
from polymarket_insider_tracker.ingestor.models import TradeEvent
from tests.fakes import resist_cancellation_for
from tests.fakes.alerts import discord_webhook
from tests.fakes.redis_await import key_count
from tests.fakes.redis_history import DelegatingRedis


def _required_token(token: str | None) -> str:
    if token is None:
        raise ValueError("expected a channel claim")
    return token


class FakeChannel:
    """Working fake channel for testing delivery outcomes without unittest.mock."""

    def __init__(
        self,
        name: str,
        *,
        should_fail: bool = False,
        should_timeout: bool = False,
    ) -> None:
        self.name = name
        self.should_fail = should_fail
        self.should_timeout = should_timeout
        self.calls: list[FormattedAlert] = []

    async def send(self, alert: FormattedAlert) -> bool:
        self.calls.append(alert)
        if self.should_timeout:
            raise TimeoutError(f"Connection to {self.name} timed out")
        return not self.should_fail


def _make_sample_alert() -> FormattedAlert:
    return FormattedAlert(
        title="High Risk Insider Alert",
        body="Suspicious trade detected",
        discord_embed={"title": "Alert"},
        telegram_markdown="*Alert*",
        plain_text="Alert",
    )


def _make_sample_assessment(
    wallet: str = "0x1234567890abcdef1234567890abcdef12345678",
    market: str = "0xmarket_condition_id",
) -> RiskAssessment:
    trade = TradeEvent(
        market_id=market,
        trade_id="trade_123",
        wallet_address=wallet,
        side="BUY",
        outcome="Yes",
        outcome_index=0,
        price=Decimal("0.50"),
        size=Decimal("10000"),
        timestamp=datetime.now(UTC),
        asset_id="token_123",
    )
    return RiskAssessment(
        trade_event=trade,
        wallet_address=wallet,
        market_id=market,
        signals_triggered=2,
        weighted_score=0.85,
        should_alert=True,
    )


@pytest.fixture
def fake_redis() -> FakeAsyncRedis:
    return FakeAsyncRedis()


@pytest.fixture
def alert_history(fake_redis: FakeAsyncRedis) -> AlertHistory:
    return AlertHistory(fake_redis, dedup_window_hours=1)


class TestChannelScopedDeduplication:
    """Test suite for channel-scoped deduplication and retry semantics."""

    @pytest.mark.asyncio
    async def test_successful_delivery_writes_channel_scoped_keys_check_1_result_all_succeeded_is_true(
        self, alert_history: AlertHistory
    ) -> None:
        discord = FakeChannel("discord")
        telegram = FakeChannel("telegram")
        dispatcher = AlertDispatcher([discord, telegram], history=alert_history)

        assessment = _make_sample_assessment()
        alert = _make_sample_alert()

        result = await dispatcher.dispatch(alert, assessment=assessment)

        assert result.all_succeeded is True

    @pytest.mark.asyncio
    async def test_successful_delivery_writes_channel_scoped_keys_check_2_len_discord_calls_1(
        self, alert_history: AlertHistory
    ) -> None:
        discord = FakeChannel("discord")
        telegram = FakeChannel("telegram")
        dispatcher = AlertDispatcher([discord, telegram], history=alert_history)

        assessment = _make_sample_assessment()
        alert = _make_sample_alert()

        await dispatcher.dispatch(alert, assessment=assessment)

        assert len(discord.calls) == 1

    @pytest.mark.asyncio
    async def test_successful_delivery_writes_channel_scoped_keys_check_3_len_telegram_calls_1(
        self, alert_history: AlertHistory
    ) -> None:
        discord = FakeChannel("discord")
        telegram = FakeChannel("telegram")
        dispatcher = AlertDispatcher([discord, telegram], history=alert_history)

        assessment = _make_sample_assessment()
        alert = _make_sample_alert()

        await dispatcher.dispatch(alert, assessment=assessment)

        assert len(telegram.calls) == 1

    @pytest.mark.asyncio
    async def test_successful_delivery_writes_channel_scoped_keys_check_4_await_fake_redis_exists_discord_key_1(
        self, fake_redis: FakeAsyncRedis, alert_history: AlertHistory
    ) -> None:
        discord = FakeChannel("discord")
        telegram = FakeChannel("telegram")
        dispatcher = AlertDispatcher([discord, telegram], history=alert_history)

        assessment = _make_sample_assessment()
        alert = _make_sample_alert()

        await dispatcher.dispatch(alert, assessment=assessment)

        discord_key = (
            f"alert:dedup:discord:{assessment.wallet_address.lower()}:{assessment.market_id}"
        )

        assert await fake_redis.exists(discord_key) == 1

    @pytest.mark.asyncio
    async def test_successful_delivery_writes_channel_scoped_keys_check_5_await_fake_redis_exists_telegram_key_1(
        self, fake_redis: FakeAsyncRedis, alert_history: AlertHistory
    ) -> None:
        discord = FakeChannel("discord")
        telegram = FakeChannel("telegram")
        dispatcher = AlertDispatcher([discord, telegram], history=alert_history)

        assessment = _make_sample_assessment()
        alert = _make_sample_alert()

        await dispatcher.dispatch(alert, assessment=assessment)

        telegram_key = (
            f"alert:dedup:telegram:{assessment.wallet_address.lower()}:{assessment.market_id}"
        )

        assert await fake_redis.exists(telegram_key) == 1

    @pytest.mark.asyncio
    async def test_successful_delivery_writes_channel_scoped_keys_check_6_0_discord_ttl_3600(
        self, fake_redis: FakeAsyncRedis, alert_history: AlertHistory
    ) -> None:
        discord = FakeChannel("discord")
        telegram = FakeChannel("telegram")
        dispatcher = AlertDispatcher([discord, telegram], history=alert_history)

        assessment = _make_sample_assessment()
        alert = _make_sample_alert()

        await dispatcher.dispatch(alert, assessment=assessment)

        discord_key = (
            f"alert:dedup:discord:{assessment.wallet_address.lower()}:{assessment.market_id}"
        )

        discord_ttl = await fake_redis.ttl(discord_key)
        assert 0 < discord_ttl <= 3600

    @pytest.mark.asyncio
    async def test_second_attempt_is_suppressed_as_duplicate_check_1_result1_disposition_delivered(
        self, alert_history: AlertHistory
    ) -> None:
        discord = FakeChannel("discord")
        telegram = FakeChannel("telegram")
        dispatcher = AlertDispatcher([discord, telegram], history=alert_history)

        assessment = _make_sample_assessment()
        alert = _make_sample_alert()

        result1 = await dispatcher.dispatch(alert, assessment=assessment)
        assert result1.disposition == "delivered"

    @pytest.mark.asyncio
    async def test_second_attempt_is_suppressed_as_duplicate_check_2_len_discord_calls_1(
        self, alert_history: AlertHistory
    ) -> None:
        discord = FakeChannel("discord")
        telegram = FakeChannel("telegram")
        dispatcher = AlertDispatcher([discord, telegram], history=alert_history)

        assessment = _make_sample_assessment()
        alert = _make_sample_alert()

        await dispatcher.dispatch(alert, assessment=assessment)
        assert len(discord.calls) == 1

    @pytest.mark.asyncio
    async def test_second_attempt_is_suppressed_as_duplicate_check_3_len_telegram_calls_1(
        self, alert_history: AlertHistory
    ) -> None:
        discord = FakeChannel("discord")
        telegram = FakeChannel("telegram")
        dispatcher = AlertDispatcher([discord, telegram], history=alert_history)

        assessment = _make_sample_assessment()
        alert = _make_sample_alert()

        await dispatcher.dispatch(alert, assessment=assessment)
        assert len(telegram.calls) == 1

    @pytest.mark.asyncio
    async def test_second_attempt_is_suppressed_as_duplicate_check_4_result2_disposition_duplicate(
        self, alert_history: AlertHistory
    ) -> None:
        discord = FakeChannel("discord")
        telegram = FakeChannel("telegram")
        dispatcher = AlertDispatcher([discord, telegram], history=alert_history)

        assessment = _make_sample_assessment()
        alert = _make_sample_alert()

        await dispatcher.dispatch(alert, assessment=assessment)

        result2 = await dispatcher.dispatch(alert, assessment=assessment)
        assert result2.disposition == "duplicate"

    @pytest.mark.asyncio
    async def test_second_attempt_is_suppressed_as_duplicate_check_5_len_discord_calls_1(
        self, alert_history: AlertHistory
    ) -> None:
        discord = FakeChannel("discord")
        telegram = FakeChannel("telegram")
        dispatcher = AlertDispatcher([discord, telegram], history=alert_history)

        assessment = _make_sample_assessment()
        alert = _make_sample_alert()

        await dispatcher.dispatch(alert, assessment=assessment)

        await dispatcher.dispatch(alert, assessment=assessment)
        assert len(discord.calls) == 1

    @pytest.mark.asyncio
    async def test_second_attempt_is_suppressed_as_duplicate_check_6_len_telegram_calls_1(
        self, alert_history: AlertHistory
    ) -> None:
        discord = FakeChannel("discord")
        telegram = FakeChannel("telegram")
        dispatcher = AlertDispatcher([discord, telegram], history=alert_history)

        assessment = _make_sample_assessment()
        alert = _make_sample_alert()

        await dispatcher.dispatch(alert, assessment=assessment)

        await dispatcher.dispatch(alert, assessment=assessment)
        assert len(telegram.calls) == 1

    @pytest.mark.asyncio
    async def test_second_attempt_is_suppressed_as_duplicate_check_7_result2_channel_statuses_discord_duplicate_telegram_duplicate(
        self, alert_history: AlertHistory
    ) -> None:
        discord = FakeChannel("discord")
        telegram = FakeChannel("telegram")
        dispatcher = AlertDispatcher([discord, telegram], history=alert_history)

        assessment = _make_sample_assessment()
        alert = _make_sample_alert()

        await dispatcher.dispatch(alert, assessment=assessment)

        result2 = await dispatcher.dispatch(alert, assessment=assessment)
        assert result2.channel_statuses == {"discord": "duplicate", "telegram": "duplicate"}

    @pytest.mark.asyncio
    async def test_partial_failure_leaves_failed_channel_eligible_for_retry_check_1_result1_disposition_partial_failure(
        self, alert_history: AlertHistory
    ) -> None:
        discord = FakeChannel("discord")
        telegram = FakeChannel("telegram", should_fail=True)
        dispatcher = AlertDispatcher([discord, telegram], history=alert_history)

        assessment = _make_sample_assessment()
        alert = _make_sample_alert()

        result1 = await dispatcher.dispatch(alert, assessment=assessment)
        assert result1.disposition == "partial_failure"

    @pytest.mark.asyncio
    async def test_partial_failure_leaves_failed_channel_eligible_for_retry_check_2_result1_channel_statuses_discord_delivered(
        self, alert_history: AlertHistory
    ) -> None:
        discord = FakeChannel("discord")
        telegram = FakeChannel("telegram", should_fail=True)
        dispatcher = AlertDispatcher([discord, telegram], history=alert_history)

        assessment = _make_sample_assessment()
        alert = _make_sample_alert()

        result1 = await dispatcher.dispatch(alert, assessment=assessment)
        assert result1.channel_statuses["discord"] == "delivered"

    @pytest.mark.asyncio
    async def test_partial_failure_leaves_failed_channel_eligible_for_retry_check_3_result1_channel_statuses_telegram_failed(
        self, alert_history: AlertHistory
    ) -> None:
        discord = FakeChannel("discord")
        telegram = FakeChannel("telegram", should_fail=True)
        dispatcher = AlertDispatcher([discord, telegram], history=alert_history)

        assessment = _make_sample_assessment()
        alert = _make_sample_alert()

        result1 = await dispatcher.dispatch(alert, assessment=assessment)
        assert result1.channel_statuses["telegram"] == "failed"

    @pytest.mark.asyncio
    async def test_partial_failure_leaves_failed_channel_eligible_for_retry_check_4_await_fake_redis_exists_discord_key_1(
        self, fake_redis: FakeAsyncRedis, alert_history: AlertHistory
    ) -> None:
        discord = FakeChannel("discord")
        telegram = FakeChannel("telegram", should_fail=True)
        dispatcher = AlertDispatcher([discord, telegram], history=alert_history)

        assessment = _make_sample_assessment()
        alert = _make_sample_alert()

        await dispatcher.dispatch(alert, assessment=assessment)

        discord_key = (
            f"alert:dedup:discord:{assessment.wallet_address.lower()}:{assessment.market_id}"
        )
        assert await fake_redis.exists(discord_key) == 1

    @pytest.mark.asyncio
    async def test_partial_failure_leaves_failed_channel_eligible_for_retry_check_5_await_fake_redis_exists_telegram_key_0(
        self, fake_redis: FakeAsyncRedis, alert_history: AlertHistory
    ) -> None:
        discord = FakeChannel("discord")
        telegram = FakeChannel("telegram", should_fail=True)
        dispatcher = AlertDispatcher([discord, telegram], history=alert_history)

        assessment = _make_sample_assessment()
        alert = _make_sample_alert()

        await dispatcher.dispatch(alert, assessment=assessment)

        telegram_key = (
            f"alert:dedup:telegram:{assessment.wallet_address.lower()}:{assessment.market_id}"
        )
        assert await fake_redis.exists(telegram_key) == 0

    @pytest.mark.asyncio
    async def test_partial_failure_leaves_failed_channel_eligible_for_retry_check_6_len_discord_calls_1(
        self, alert_history: AlertHistory
    ) -> None:
        discord = FakeChannel("discord")
        telegram = FakeChannel("telegram", should_fail=True)
        dispatcher = AlertDispatcher([discord, telegram], history=alert_history)

        assessment = _make_sample_assessment()
        alert = _make_sample_alert()

        await dispatcher.dispatch(alert, assessment=assessment)

        # Now fix telegram channel and dispatch again
        telegram.should_fail = False
        await dispatcher.dispatch(alert, assessment=assessment)

        # Discord was suppressed (duplicate); Telegram was retried and succeeded
        assert len(discord.calls) == 1

    @pytest.mark.asyncio
    async def test_partial_failure_leaves_failed_channel_eligible_for_retry_check_7_len_telegram_calls_2(
        self, alert_history: AlertHistory
    ) -> None:
        discord = FakeChannel("discord")
        telegram = FakeChannel("telegram", should_fail=True)
        dispatcher = AlertDispatcher([discord, telegram], history=alert_history)

        assessment = _make_sample_assessment()
        alert = _make_sample_alert()

        await dispatcher.dispatch(alert, assessment=assessment)

        # Now fix telegram channel and dispatch again
        telegram.should_fail = False
        await dispatcher.dispatch(alert, assessment=assessment)

        # Discord was suppressed (duplicate); Telegram was retried and succeeded
        assert len(telegram.calls) == 2

    @pytest.mark.asyncio
    async def test_partial_failure_leaves_failed_channel_eligible_for_retry_check_8_result2_channel_statuses_discord_duplicate(
        self, alert_history: AlertHistory
    ) -> None:
        discord = FakeChannel("discord")
        telegram = FakeChannel("telegram", should_fail=True)
        dispatcher = AlertDispatcher([discord, telegram], history=alert_history)

        assessment = _make_sample_assessment()
        alert = _make_sample_alert()

        await dispatcher.dispatch(alert, assessment=assessment)

        # Now fix telegram channel and dispatch again
        telegram.should_fail = False
        result2 = await dispatcher.dispatch(alert, assessment=assessment)

        # Discord was suppressed (duplicate); Telegram was retried and succeeded
        assert result2.channel_statuses["discord"] == "duplicate"

    @pytest.mark.asyncio
    async def test_partial_failure_leaves_failed_channel_eligible_for_retry_check_9_result2_channel_statuses_telegram_delivered(
        self, alert_history: AlertHistory
    ) -> None:
        discord = FakeChannel("discord")
        telegram = FakeChannel("telegram", should_fail=True)
        dispatcher = AlertDispatcher([discord, telegram], history=alert_history)

        assessment = _make_sample_assessment()
        alert = _make_sample_alert()

        await dispatcher.dispatch(alert, assessment=assessment)

        # Now fix telegram channel and dispatch again
        telegram.should_fail = False
        result2 = await dispatcher.dispatch(alert, assessment=assessment)

        # Discord was suppressed (duplicate); Telegram was retried and succeeded
        assert result2.channel_statuses["telegram"] == "delivered"

    @pytest.mark.asyncio
    async def test_partial_failure_leaves_failed_channel_eligible_for_retry_check_10_await_fake_redis_exists_telegram_key_1(
        self, fake_redis: FakeAsyncRedis, alert_history: AlertHistory
    ) -> None:
        discord = FakeChannel("discord")
        telegram = FakeChannel("telegram", should_fail=True)
        dispatcher = AlertDispatcher([discord, telegram], history=alert_history)

        assessment = _make_sample_assessment()
        alert = _make_sample_alert()

        await dispatcher.dispatch(alert, assessment=assessment)

        telegram_key = (
            f"alert:dedup:telegram:{assessment.wallet_address.lower()}:{assessment.market_id}"
        )

        # Now fix telegram channel and dispatch again
        telegram.should_fail = False
        await dispatcher.dispatch(alert, assessment=assessment)

        # Discord was suppressed (duplicate); Telegram was retried and succeeded
        assert await fake_redis.exists(telegram_key) == 1

    @pytest.mark.asyncio
    async def test_dry_run_makes_zero_calls_and_writes_zero_keys_check_1_result_dry_run_is_true(
        self, alert_history: AlertHistory
    ) -> None:
        discord = FakeChannel("discord")
        telegram = FakeChannel("telegram")
        dispatcher = AlertDispatcher([discord, telegram], history=alert_history, dry_run=True)

        assessment = _make_sample_assessment()
        alert = _make_sample_alert()

        result = await dispatcher.dispatch(alert, assessment=assessment)

        assert result.dry_run is True

    @pytest.mark.asyncio
    async def test_dry_run_makes_zero_calls_and_writes_zero_keys_check_2_result_disposition_dry_run(
        self, alert_history: AlertHistory
    ) -> None:
        discord = FakeChannel("discord")
        telegram = FakeChannel("telegram")
        dispatcher = AlertDispatcher([discord, telegram], history=alert_history, dry_run=True)

        assessment = _make_sample_assessment()
        alert = _make_sample_alert()

        result = await dispatcher.dispatch(alert, assessment=assessment)

        assert result.disposition == "dry_run"

    @pytest.mark.asyncio
    async def test_dry_run_makes_zero_calls_and_writes_zero_keys_check_3_len_discord_calls_0(
        self, alert_history: AlertHistory
    ) -> None:
        discord = FakeChannel("discord")
        telegram = FakeChannel("telegram")
        dispatcher = AlertDispatcher([discord, telegram], history=alert_history, dry_run=True)

        assessment = _make_sample_assessment()
        alert = _make_sample_alert()

        await dispatcher.dispatch(alert, assessment=assessment)

        assert len(discord.calls) == 0

    @pytest.mark.asyncio
    async def test_dry_run_makes_zero_calls_and_writes_zero_keys_check_4_len_telegram_calls_0(
        self, alert_history: AlertHistory
    ) -> None:
        discord = FakeChannel("discord")
        telegram = FakeChannel("telegram")
        dispatcher = AlertDispatcher([discord, telegram], history=alert_history, dry_run=True)

        assessment = _make_sample_assessment()
        alert = _make_sample_alert()

        await dispatcher.dispatch(alert, assessment=assessment)

        assert len(telegram.calls) == 0

    @pytest.mark.asyncio
    async def test_dry_run_makes_zero_calls_and_writes_zero_keys_check_5_await_key_count_fake_redis_0(
        self, fake_redis: FakeAsyncRedis, alert_history: AlertHistory
    ) -> None:
        discord = FakeChannel("discord")
        telegram = FakeChannel("telegram")
        dispatcher = AlertDispatcher([discord, telegram], history=alert_history, dry_run=True)

        assessment = _make_sample_assessment()
        alert = _make_sample_alert()

        await dispatcher.dispatch(alert, assessment=assessment)

        assert await key_count(fake_redis) == 0

    @pytest.mark.asyncio
    async def test_ambiguity_timeout_sets_60s_key_and_suppresses_then_allows_check_1_result1_channel_statuses_discord_ambiguous(
        self, alert_history: AlertHistory
    ) -> None:
        discord = FakeChannel("discord", should_timeout=True)
        dispatcher = AlertDispatcher([discord], history=alert_history)

        assessment = _make_sample_assessment()
        alert = _make_sample_alert()

        # First dispatch times out
        result1 = await dispatcher.dispatch(alert, assessment=assessment)
        assert result1.channel_statuses["discord"] == "ambiguous"

    @pytest.mark.asyncio
    async def test_ambiguity_timeout_sets_60s_key_and_suppresses_then_allows_check_2_await_fake_redis_exists_ambiguous_key_1(
        self, fake_redis: FakeAsyncRedis, alert_history: AlertHistory
    ) -> None:
        discord = FakeChannel("discord", should_timeout=True)
        dispatcher = AlertDispatcher([discord], history=alert_history)

        assessment = _make_sample_assessment()
        alert = _make_sample_alert()

        # First dispatch times out
        await dispatcher.dispatch(alert, assessment=assessment)

        ambiguous_key = (
            f"alert:ambiguous:discord:{assessment.wallet_address.lower()}:{assessment.market_id}"
        )

        assert await fake_redis.exists(ambiguous_key) == 1

    @pytest.mark.asyncio
    async def test_ambiguity_timeout_sets_60s_key_and_suppresses_then_allows_check_3_await_fake_redis_exists_dedup_key_0(
        self, fake_redis: FakeAsyncRedis, alert_history: AlertHistory
    ) -> None:
        discord = FakeChannel("discord", should_timeout=True)
        dispatcher = AlertDispatcher([discord], history=alert_history)

        assessment = _make_sample_assessment()
        alert = _make_sample_alert()

        # First dispatch times out
        await dispatcher.dispatch(alert, assessment=assessment)

        dedup_key = (
            f"alert:dedup:discord:{assessment.wallet_address.lower()}:{assessment.market_id}"
        )

        assert await fake_redis.exists(dedup_key) == 0

    @pytest.mark.asyncio
    async def test_ambiguity_timeout_sets_60s_key_and_suppresses_then_allows_check_4_0_ttl_60(
        self, fake_redis: FakeAsyncRedis, alert_history: AlertHistory
    ) -> None:
        discord = FakeChannel("discord", should_timeout=True)
        dispatcher = AlertDispatcher([discord], history=alert_history)

        assessment = _make_sample_assessment()
        alert = _make_sample_alert()

        # First dispatch times out
        await dispatcher.dispatch(alert, assessment=assessment)

        ambiguous_key = (
            f"alert:ambiguous:discord:{assessment.wallet_address.lower()}:{assessment.market_id}"
        )

        ttl = await fake_redis.ttl(ambiguous_key)
        assert 0 < ttl <= 60

    @pytest.mark.asyncio
    async def test_ambiguity_timeout_sets_60s_key_and_suppresses_then_allows_check_5_len_discord_calls_1(
        self, fake_redis: FakeAsyncRedis, alert_history: AlertHistory
    ) -> None:
        discord = FakeChannel("discord", should_timeout=True)
        dispatcher = AlertDispatcher([discord], history=alert_history)

        assessment = _make_sample_assessment()
        alert = _make_sample_alert()

        # First dispatch times out
        await dispatcher.dispatch(alert, assessment=assessment)

        ambiguous_key = (
            f"alert:ambiguous:discord:{assessment.wallet_address.lower()}:{assessment.market_id}"
        )

        await fake_redis.ttl(ambiguous_key)

        # Second immediate dispatch is suppressed while ambiguity key is active
        await dispatcher.dispatch(alert, assessment=assessment)
        assert len(discord.calls) == 1  # Not called again

    @pytest.mark.asyncio
    async def test_ambiguity_timeout_sets_60s_key_and_suppresses_then_allows_check_6_result2_channel_statuses_discord_ambiguous_timeout(
        self, fake_redis: FakeAsyncRedis, alert_history: AlertHistory
    ) -> None:
        discord = FakeChannel("discord", should_timeout=True)
        dispatcher = AlertDispatcher([discord], history=alert_history)

        assessment = _make_sample_assessment()
        alert = _make_sample_alert()

        # First dispatch times out
        await dispatcher.dispatch(alert, assessment=assessment)

        ambiguous_key = (
            f"alert:ambiguous:discord:{assessment.wallet_address.lower()}:{assessment.market_id}"
        )

        await fake_redis.ttl(ambiguous_key)

        # Second immediate dispatch is suppressed while ambiguity key is active
        result2 = await dispatcher.dispatch(alert, assessment=assessment)
        assert result2.channel_statuses["discord"] == "ambiguous_timeout"

    @pytest.mark.asyncio
    async def test_ambiguity_timeout_sets_60s_key_and_suppresses_then_allows_check_7_len_discord_calls_2(
        self, fake_redis: FakeAsyncRedis, alert_history: AlertHistory
    ) -> None:
        discord = FakeChannel("discord", should_timeout=True)
        dispatcher = AlertDispatcher([discord], history=alert_history)

        assessment = _make_sample_assessment()
        alert = _make_sample_alert()

        # First dispatch times out
        await dispatcher.dispatch(alert, assessment=assessment)

        ambiguous_key = (
            f"alert:ambiguous:discord:{assessment.wallet_address.lower()}:{assessment.market_id}"
        )

        await fake_redis.ttl(ambiguous_key)

        # Second immediate dispatch is suppressed while ambiguity key is active
        await dispatcher.dispatch(alert, assessment=assessment)

        # Simulate expiry of ambiguity key (TTL expires after 60s)
        await fake_redis.delete(ambiguous_key)
        discord.should_timeout = False

        # Third dispatch after expiry is eligible for retry
        await dispatcher.dispatch(alert, assessment=assessment)
        assert len(discord.calls) == 2

    @pytest.mark.asyncio
    async def test_ambiguity_timeout_sets_60s_key_and_suppresses_then_allows_check_8_result3_channel_statuses_discord_delivered(
        self, fake_redis: FakeAsyncRedis, alert_history: AlertHistory
    ) -> None:
        discord = FakeChannel("discord", should_timeout=True)
        dispatcher = AlertDispatcher([discord], history=alert_history)

        assessment = _make_sample_assessment()
        alert = _make_sample_alert()

        # First dispatch times out
        await dispatcher.dispatch(alert, assessment=assessment)

        ambiguous_key = (
            f"alert:ambiguous:discord:{assessment.wallet_address.lower()}:{assessment.market_id}"
        )

        await fake_redis.ttl(ambiguous_key)

        # Second immediate dispatch is suppressed while ambiguity key is active
        await dispatcher.dispatch(alert, assessment=assessment)

        # Simulate expiry of ambiguity key (TTL expires after 60s)
        await fake_redis.delete(ambiguous_key)
        discord.should_timeout = False

        # Third dispatch after expiry is eligible for retry
        result3 = await dispatcher.dispatch(alert, assessment=assessment)
        assert result3.channel_statuses["discord"] == "delivered"

    @pytest.mark.asyncio
    async def test_ambiguity_timeout_sets_60s_key_and_suppresses_then_allows_check_9_await_fake_redis_exists_dedup_key_1(
        self, fake_redis: FakeAsyncRedis, alert_history: AlertHistory
    ) -> None:
        discord = FakeChannel("discord", should_timeout=True)
        dispatcher = AlertDispatcher([discord], history=alert_history)

        assessment = _make_sample_assessment()
        alert = _make_sample_alert()

        # First dispatch times out
        await dispatcher.dispatch(alert, assessment=assessment)

        ambiguous_key = (
            f"alert:ambiguous:discord:{assessment.wallet_address.lower()}:{assessment.market_id}"
        )
        dedup_key = (
            f"alert:dedup:discord:{assessment.wallet_address.lower()}:{assessment.market_id}"
        )

        await fake_redis.ttl(ambiguous_key)

        # Second immediate dispatch is suppressed while ambiguity key is active
        await dispatcher.dispatch(alert, assessment=assessment)

        # Simulate expiry of ambiguity key (TTL expires after 60s)
        await fake_redis.delete(ambiguous_key)
        discord.should_timeout = False

        # Third dispatch after expiry is eligible for retry
        await dispatcher.dispatch(alert, assessment=assessment)
        assert await fake_redis.exists(dedup_key) == 1

    @pytest.mark.asyncio
    async def test_wallet_address_is_normalized_to_lowercase(
        self, fake_redis: FakeAsyncRedis, alert_history: AlertHistory
    ) -> None:
        """Mixed-case wallet addresses normalize to lowercase in dedup keys."""
        discord = FakeChannel("discord")
        dispatcher = AlertDispatcher([discord], history=alert_history)

        mixed_wallet = "0xAbCdEf1234567890AbCdEf1234567890AbCdEf12"
        lower_wallet = mixed_wallet.lower()
        market = "0xmarket_cond"

        assessment = _make_sample_assessment(wallet=mixed_wallet, market=market)
        alert = _make_sample_alert()

        await dispatcher.dispatch(alert, assessment=assessment)

        expected_key = f"alert:dedup:discord:{lower_wallet}:{market}"
        assert await fake_redis.exists(expected_key) == 1

    @pytest.mark.asyncio
    async def test_real_channel_read_timeout_is_ambiguous_not_failed_check_1_len_server_requests_1(
        self,
        alert_history: AlertHistory,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        channel = DiscordChannel(
            webhook_url="https://discord.com/api/webhooks/123/abc",
            max_retries=3,
            retry_delay=0.01,
        )
        server = discord_webhook(network_error=httpx.ReadTimeout("read timed out"))
        monkeypatch.setattr(httpx, "AsyncClient", server.client_factory(httpx.AsyncClient))
        dispatcher = AlertDispatcher([channel], history=alert_history)

        assessment = _make_sample_assessment()
        await dispatcher.dispatch(_make_sample_alert(), assessment=assessment)

        # Exactly one HTTP attempt: no channel-internal re-post of a possibly accepted payload
        assert len(server.requests) == 1

    @pytest.mark.asyncio
    async def test_real_channel_read_timeout_is_ambiguous_not_failed_check_2_result_channel_statuses_discord_ambiguous(
        self,
        alert_history: AlertHistory,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        channel = DiscordChannel(
            webhook_url="https://discord.com/api/webhooks/123/abc",
            max_retries=3,
            retry_delay=0.01,
        )
        server = discord_webhook(network_error=httpx.ReadTimeout("read timed out"))
        monkeypatch.setattr(httpx, "AsyncClient", server.client_factory(httpx.AsyncClient))
        dispatcher = AlertDispatcher([channel], history=alert_history)

        assessment = _make_sample_assessment()
        result = await dispatcher.dispatch(_make_sample_alert(), assessment=assessment)

        # Exactly one HTTP attempt: no channel-internal re-post of a possibly accepted payload
        assert result.channel_statuses["discord"] == "ambiguous"

    @pytest.mark.asyncio
    async def test_real_channel_read_timeout_is_ambiguous_not_failed_check_3_result_disposition_ambiguous(
        self,
        alert_history: AlertHistory,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        channel = DiscordChannel(
            webhook_url="https://discord.com/api/webhooks/123/abc",
            max_retries=3,
            retry_delay=0.01,
        )
        server = discord_webhook(network_error=httpx.ReadTimeout("read timed out"))
        monkeypatch.setattr(httpx, "AsyncClient", server.client_factory(httpx.AsyncClient))
        dispatcher = AlertDispatcher([channel], history=alert_history)

        assessment = _make_sample_assessment()
        result = await dispatcher.dispatch(_make_sample_alert(), assessment=assessment)

        # Exactly one HTTP attempt: no channel-internal re-post of a possibly accepted payload
        assert result.disposition == "ambiguous"

    @pytest.mark.asyncio
    async def test_real_channel_read_timeout_is_ambiguous_not_failed_check_4_await_fake_redis_exists_ambiguous_key_1(
        self,
        fake_redis: FakeAsyncRedis,
        alert_history: AlertHistory,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        channel = DiscordChannel(
            webhook_url="https://discord.com/api/webhooks/123/abc",
            max_retries=3,
            retry_delay=0.01,
        )
        server = discord_webhook(network_error=httpx.ReadTimeout("read timed out"))
        monkeypatch.setattr(httpx, "AsyncClient", server.client_factory(httpx.AsyncClient))
        dispatcher = AlertDispatcher([channel], history=alert_history)

        assessment = _make_sample_assessment()
        await dispatcher.dispatch(_make_sample_alert(), assessment=assessment)

        # Exactly one HTTP attempt: no channel-internal re-post of a possibly accepted payload

        ambiguous_key = (
            f"alert:ambiguous:discord:{assessment.wallet_address.lower()}:{assessment.market_id}"
        )
        assert await fake_redis.exists(ambiguous_key) == 1

    @pytest.mark.asyncio
    async def test_real_channel_read_timeout_is_ambiguous_not_failed_check_5_await_fake_redis_exists_dedup_key_0(
        self,
        fake_redis: FakeAsyncRedis,
        alert_history: AlertHistory,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        channel = DiscordChannel(
            webhook_url="https://discord.com/api/webhooks/123/abc",
            max_retries=3,
            retry_delay=0.01,
        )
        server = discord_webhook(network_error=httpx.ReadTimeout("read timed out"))
        monkeypatch.setattr(httpx, "AsyncClient", server.client_factory(httpx.AsyncClient))
        dispatcher = AlertDispatcher([channel], history=alert_history)

        assessment = _make_sample_assessment()
        await dispatcher.dispatch(_make_sample_alert(), assessment=assessment)

        # Exactly one HTTP attempt: no channel-internal re-post of a possibly accepted payload

        dedup_key = (
            f"alert:dedup:discord:{assessment.wallet_address.lower()}:{assessment.market_id}"
        )
        assert await fake_redis.exists(dedup_key) == 0

    @pytest.mark.asyncio
    async def test_dedup_ttl_honors_configured_window_seconds(
        self, fake_redis: FakeAsyncRedis
    ) -> None:
        """The dedup key TTL must match dedup_window_seconds, not an hour-rounded value."""
        history = AlertHistory(fake_redis, dedup_window_seconds=1800)
        await history.record_channel_delivery("discord", "0xAbC", "market1")

        key = history.get_channel_dedup_key("discord", "0xAbC", "market1")
        ttl = await fake_redis.ttl(key)
        assert 0 < ttl <= 1800

    @pytest.mark.asyncio
    async def test_dedup_state_outage_does_not_block_delivery_check_1_len_discord_calls_1(
        self,
    ) -> None:

        class BrokenRedis(DelegatingRedis):
            async def exists(self, *_names: str) -> object:
                raise ConnectionError("redis unavailable")

            async def set(self, *_args: object, **_kwargs: object) -> object:
                raise ConnectionError("redis unavailable")

        history = AlertHistory(BrokenRedis(FakeAsyncRedis()), dedup_window_hours=1)
        discord = FakeChannel("discord")
        dispatcher = AlertDispatcher([discord], history=history)

        await dispatcher.dispatch(_make_sample_alert(), assessment=_make_sample_assessment())

        assert len(discord.calls) == 1

    @pytest.mark.asyncio
    async def test_dedup_state_outage_does_not_block_delivery_check_2_result_channel_statuses_discord_delivered(
        self,
    ) -> None:

        class BrokenRedis(DelegatingRedis):
            async def exists(self, *_names: str) -> object:
                raise ConnectionError("redis unavailable")

            async def set(self, *_args: object, **_kwargs: object) -> object:
                raise ConnectionError("redis unavailable")

        history = AlertHistory(BrokenRedis(FakeAsyncRedis()), dedup_window_hours=1)
        discord = FakeChannel("discord")
        dispatcher = AlertDispatcher([discord], history=history)

        result = await dispatcher.dispatch(
            _make_sample_alert(), assessment=_make_sample_assessment()
        )

        assert result.channel_statuses["discord"] == "delivered"

    @pytest.mark.asyncio
    async def test_dedup_state_outage_does_not_block_delivery_check_3_result_disposition_delivered(
        self,
    ) -> None:

        class BrokenRedis(DelegatingRedis):
            async def exists(self, *_names: str) -> object:
                raise ConnectionError("redis unavailable")

            async def set(self, *_args: object, **_kwargs: object) -> object:
                raise ConnectionError("redis unavailable")

        history = AlertHistory(BrokenRedis(FakeAsyncRedis()), dedup_window_hours=1)
        discord = FakeChannel("discord")
        dispatcher = AlertDispatcher([discord], history=history)

        result = await dispatcher.dispatch(
            _make_sample_alert(), assessment=_make_sample_assessment()
        )

        assert result.disposition == "delivered"


class YieldingChannel:
    """Working fake whose send yields to the event loop, exposing check-then-act races."""

    def __init__(self, name: str) -> None:
        self.name = name
        self.sends = 0

    async def send(self, alert: FormattedAlert) -> bool:
        _ = alert
        await asyncio.sleep(0.01)
        self.sends += 1
        return True


class TestConcurrentDispatchAtomicity:
    """The suppression check and send must be atomic per delivery identity (G-018, FR-010)."""

    @pytest.mark.asyncio
    async def test_concurrent_dispatch_of_same_identity_delivers_exactly_once_check_1_channel_sends_1(
        self, alert_history: AlertHistory
    ) -> None:
        channel = YieldingChannel("discord")
        dispatcher = AlertDispatcher([channel], history=alert_history)
        assessment = _make_sample_assessment()
        alert = _make_sample_alert()

        await asyncio.gather(
            dispatcher.dispatch(alert, assessment=assessment),
            dispatcher.dispatch(alert, assessment=assessment),
        )

        assert channel.sends == 1

    @pytest.mark.asyncio
    async def test_concurrent_dispatch_of_same_identity_delivers_exactly_once_check_2_dispositions_ambiguous_delivered(
        self, alert_history: AlertHistory
    ) -> None:
        channel = YieldingChannel("discord")
        dispatcher = AlertDispatcher([channel], history=alert_history)
        assessment = _make_sample_assessment()
        alert = _make_sample_alert()

        first, second = await asyncio.gather(
            dispatcher.dispatch(alert, assessment=assessment),
            dispatcher.dispatch(alert, assessment=assessment),
        )

        dispositions = sorted((first.disposition, second.disposition))
        assert dispositions == ["ambiguous", "delivered"]

    @pytest.mark.asyncio
    async def test_confirmed_failure_leaves_no_claim_and_stays_immediately_eligible_check_1_result_channel_statuses_discord_failed(
        self, alert_history: AlertHistory
    ) -> None:
        channel = FakeChannel("discord", should_fail=True)
        dispatcher = AlertDispatcher([channel], history=alert_history)
        assessment = _make_sample_assessment()
        alert = _make_sample_alert()

        result = await dispatcher.dispatch(alert, assessment=assessment)

        assert result.channel_statuses["discord"] == "failed"

    @pytest.mark.asyncio
    async def test_confirmed_failure_leaves_no_claim_and_stays_immediately_eligible_check_2_await_key_count_fake_redis_0(
        self, fake_redis: FakeAsyncRedis, alert_history: AlertHistory
    ) -> None:
        channel = FakeChannel("discord", should_fail=True)
        dispatcher = AlertDispatcher([channel], history=alert_history)
        assessment = _make_sample_assessment()
        alert = _make_sample_alert()

        await dispatcher.dispatch(alert, assessment=assessment)

        assert await key_count(fake_redis) == 0

    @pytest.mark.asyncio
    async def test_confirmed_failure_leaves_no_claim_and_stays_immediately_eligible_check_3_retry_channel_statuses_discord_delivered(
        self, alert_history: AlertHistory
    ) -> None:
        channel = FakeChannel("discord", should_fail=True)
        dispatcher = AlertDispatcher([channel], history=alert_history)
        assessment = _make_sample_assessment()
        alert = _make_sample_alert()

        await dispatcher.dispatch(alert, assessment=assessment)

        channel.should_fail = False
        retry = await dispatcher.dispatch(alert, assessment=assessment)
        assert retry.channel_statuses["discord"] == "delivered"

    @pytest.mark.asyncio
    async def test_confirmed_failure_leaves_no_claim_and_stays_immediately_eligible_check_4_len_channel_calls_2(
        self, alert_history: AlertHistory
    ) -> None:
        channel = FakeChannel("discord", should_fail=True)
        dispatcher = AlertDispatcher([channel], history=alert_history)
        assessment = _make_sample_assessment()
        alert = _make_sample_alert()

        await dispatcher.dispatch(alert, assessment=assessment)

        channel.should_fail = False
        await dispatcher.dispatch(alert, assessment=assessment)
        assert len(channel.calls) == 2


class SlowChannel:
    """Working fake whose send takes longer than the configured deadline."""

    def __init__(self, name: str, delay: float) -> None:
        self.name = name
        self.delay = delay
        self.completed_sends = 0

    async def send(self, alert: FormattedAlert) -> bool:
        _ = alert
        await asyncio.sleep(self.delay)
        self.completed_sends += 1
        return True


class TestClaimOwnershipAndLease:
    """The in-flight claim is owned, lease-bounded, and safe across expiry (G-018 residual)."""

    @pytest.mark.asyncio
    async def test_claim_returns_unique_ownership_token_check_1_token_is_not_none(
        self, alert_history: AlertHistory
    ) -> None:
        token = await alert_history.claim_channel_send("discord", "0xW", "0xM")
        assert token is not None

    @pytest.mark.asyncio
    async def test_claim_returns_unique_ownership_token_check_2_await_alert_history_claim_channel_send_discord_0xw_0xm_is_none(
        self, alert_history: AlertHistory
    ) -> None:
        await alert_history.claim_channel_send("discord", "0xW", "0xM")
        assert await alert_history.claim_channel_send("discord", "0xW", "0xM") is None

    @pytest.mark.asyncio
    async def test_stale_owner_cannot_release_a_newer_claim_check_1_stale_token_is_not_none(
        self, alert_history: AlertHistory
    ) -> None:
        stale_token = await alert_history.claim_channel_send("discord", "0xW", "0xM", ttl=1)
        assert stale_token is not None

    @pytest.mark.asyncio
    async def test_stale_owner_cannot_release_a_newer_claim_check_2_new_token_is_not_none(
        self, alert_history: AlertHistory
    ) -> None:
        await alert_history.claim_channel_send("discord", "0xW", "0xM", ttl=1)
        await asyncio.sleep(1.1)

        new_token = await alert_history.claim_channel_send("discord", "0xW", "0xM", ttl=60)
        assert new_token is not None

    @pytest.mark.asyncio
    async def test_stale_owner_cannot_release_a_newer_claim_check_3_released_is_false(
        self, alert_history: AlertHistory
    ) -> None:
        stale_token = _required_token(
            await alert_history.claim_channel_send("discord", "0xW", "0xM", ttl=1)
        )
        await asyncio.sleep(1.1)

        await alert_history.claim_channel_send("discord", "0xW", "0xM", ttl=60)

        released = await alert_history.release_channel_claim("discord", "0xW", "0xM", stale_token)

        assert released is False

    @pytest.mark.asyncio
    async def test_stale_owner_cannot_release_a_newer_claim_check_4_await_fake_redis_get_key_new_token_encode(
        self, fake_redis: FakeAsyncRedis, alert_history: AlertHistory
    ) -> None:
        stale_token = _required_token(
            await alert_history.claim_channel_send("discord", "0xW", "0xM", ttl=1)
        )
        await asyncio.sleep(1.1)

        new_token = _required_token(
            await alert_history.claim_channel_send("discord", "0xW", "0xM", ttl=60)
        )

        await alert_history.release_channel_claim("discord", "0xW", "0xM", stale_token)

        key = alert_history.get_channel_ambiguous_key("discord", "0xW", "0xM")
        assert await fake_redis.get(key) == new_token.encode()

    @pytest.mark.asyncio
    async def test_owner_release_deletes_only_its_own_claim_check_1_token_is_not_none(
        self, alert_history: AlertHistory
    ) -> None:
        token = await alert_history.claim_channel_send("discord", "0xW", "0xM")
        assert token is not None

    @pytest.mark.asyncio
    async def test_owner_release_deletes_only_its_own_claim_check_2_await_alert_history_release_channel_claim_discord_0xw_0xm_token_i(
        self, alert_history: AlertHistory
    ) -> None:
        token = _required_token(await alert_history.claim_channel_send("discord", "0xW", "0xM"))
        assert await alert_history.release_channel_claim("discord", "0xW", "0xM", token) is True

    @pytest.mark.asyncio
    async def test_owner_release_deletes_only_its_own_claim_check_3_await_key_count_fake_redis_0(
        self, fake_redis: FakeAsyncRedis, alert_history: AlertHistory
    ) -> None:
        token = _required_token(await alert_history.claim_channel_send("discord", "0xW", "0xM"))
        await alert_history.release_channel_claim("discord", "0xW", "0xM", token)

        assert await key_count(fake_redis) == 0

    @pytest.mark.asyncio
    async def test_expired_claim_leaves_identity_eligible_again_check_1_first_is_not_none(
        self, alert_history: AlertHistory
    ) -> None:
        first = await alert_history.claim_channel_send("discord", "0xW", "0xM", ttl=1)
        assert first is not None

    @pytest.mark.asyncio
    async def test_expired_claim_leaves_identity_eligible_again_check_2_second_is_not_none(
        self, alert_history: AlertHistory
    ) -> None:
        await alert_history.claim_channel_send("discord", "0xW", "0xM", ttl=1)
        await asyncio.sleep(1.1)
        second = await alert_history.claim_channel_send("discord", "0xW", "0xM", ttl=1)
        assert second is not None

    @pytest.mark.asyncio
    async def test_expired_claim_leaves_identity_eligible_again_check_3_second_first(
        self, alert_history: AlertHistory
    ) -> None:
        first = await alert_history.claim_channel_send("discord", "0xW", "0xM", ttl=1)
        await asyncio.sleep(1.1)
        second = await alert_history.claim_channel_send("discord", "0xW", "0xM", ttl=1)
        assert second != first

    @pytest.mark.asyncio
    async def test_send_deadline_must_stay_inside_claim_lease(self) -> None:
        with pytest.raises(ValueError):
            AlertDispatcher([], claim_ttl_seconds=1, send_deadline_seconds=1.0)

    @pytest.mark.asyncio
    async def test_send_is_cut_off_before_the_claim_can_expire_check_1_result_channel_statuses_discord_ambiguous(
        self, alert_history: AlertHistory
    ) -> None:
        channel = SlowChannel("discord", delay=10.0)
        dispatcher = AlertDispatcher(
            [channel],
            history=alert_history,
            claim_ttl_seconds=2,
            send_deadline_seconds=0.1,
        )
        assessment = _make_sample_assessment()

        result = await asyncio.wait_for(
            dispatcher.dispatch(_make_sample_alert(), assessment=assessment), timeout=1.0
        )

        try:
            assert result.channel_statuses["discord"] == "ambiguous"
        finally:
            await asyncio.wait_for(dispatcher.join_abandoned_sends(), timeout=2.0)

    @pytest.mark.asyncio
    async def test_send_is_cut_off_before_the_claim_can_expire_check_2_channel_completed_sends_0(
        self, alert_history: AlertHistory
    ) -> None:
        channel = SlowChannel("discord", delay=10.0)
        dispatcher = AlertDispatcher(
            [channel],
            history=alert_history,
            claim_ttl_seconds=2,
            send_deadline_seconds=0.1,
        )
        assessment = _make_sample_assessment()

        await asyncio.wait_for(
            dispatcher.dispatch(_make_sample_alert(), assessment=assessment), timeout=1.0
        )

        try:
            assert channel.completed_sends == 0
        finally:
            await asyncio.wait_for(dispatcher.join_abandoned_sends(), timeout=2.0)

    @pytest.mark.asyncio
    async def test_send_is_cut_off_before_the_claim_can_expire_check_3_await_fake_redis_exists_key_1(
        self, fake_redis: FakeAsyncRedis, alert_history: AlertHistory
    ) -> None:
        channel = SlowChannel("discord", delay=10.0)
        dispatcher = AlertDispatcher(
            [channel],
            history=alert_history,
            claim_ttl_seconds=2,
            send_deadline_seconds=0.1,
        )
        assessment = _make_sample_assessment()

        await asyncio.wait_for(
            dispatcher.dispatch(_make_sample_alert(), assessment=assessment), timeout=1.0
        )

        key = alert_history.get_channel_ambiguous_key(
            "discord", assessment.wallet_address, assessment.market_id
        )
        try:
            assert await fake_redis.exists(key) == 1
        finally:
            await asyncio.wait_for(dispatcher.join_abandoned_sends(), timeout=2.0)

    @pytest.mark.asyncio
    async def test_slow_send_and_lease_expiry_never_double_deliver_check_1_channel_completed_sends_0(
        self, alert_history: AlertHistory
    ) -> None:
        channel = SlowChannel("discord", delay=1.5)
        dispatcher = AlertDispatcher(
            [channel],
            history=alert_history,
            claim_ttl_seconds=1,
            send_deadline_seconds=0.5,
        )
        assessment = _make_sample_assessment()
        alert = _make_sample_alert()

        first_task = asyncio.create_task(dispatcher.dispatch(alert, assessment=assessment))
        await asyncio.sleep(0.2)
        second_task = asyncio.create_task(dispatcher.dispatch(alert, assessment=assessment))
        await asyncio.gather(first_task, second_task)

        try:
            assert channel.completed_sends == 0
        finally:
            await asyncio.wait_for(dispatcher.join_abandoned_sends(), timeout=2.0)

    @pytest.mark.asyncio
    async def test_slow_send_and_lease_expiry_never_double_deliver_check_2_statuses_ambiguous_ambiguous_timeout(
        self, alert_history: AlertHistory
    ) -> None:
        channel = SlowChannel("discord", delay=1.5)
        dispatcher = AlertDispatcher(
            [channel],
            history=alert_history,
            claim_ttl_seconds=1,
            send_deadline_seconds=0.5,
        )
        assessment = _make_sample_assessment()
        alert = _make_sample_alert()

        first_task = asyncio.create_task(dispatcher.dispatch(alert, assessment=assessment))
        await asyncio.sleep(0.2)
        second_task = asyncio.create_task(dispatcher.dispatch(alert, assessment=assessment))
        first, second = await asyncio.gather(first_task, second_task)

        statuses = sorted((first.channel_statuses["discord"], second.channel_statuses["discord"]))
        try:
            assert statuses == ["ambiguous", "ambiguous_timeout"]
        finally:
            await asyncio.wait_for(dispatcher.join_abandoned_sends(), timeout=2.0)


class CancellationResistantChannel:
    """Send that suppresses cancellation and only returns success after ``delay``.

    Models an HTTP stack (or misbehaving channel) that refuses to stop when the
    dispatcher's logical deadline cancels it, exposing the round-4 lease-expiry race.
    """

    def __init__(self, name: str, delay: float) -> None:
        self.name = name
        self.delay = delay
        self.calls = 0
        self.completed_sends = 0

    async def send(self, alert: FormattedAlert) -> bool:
        _ = alert
        self.calls += 1
        await resist_cancellation_for(self.delay)
        self.completed_sends += 1
        return True


class TestCancellationResistantSendClaimGuard:
    """Round-4 finding 2: a claim can never expire while a cancellation-suppressing
    send continues, and a late return never counts as delivered."""

    @pytest.mark.asyncio
    async def test_claim_survives_lease_expiry_while_resistant_send_runs_check_1_first_channel_statuses_discord_ambiguous(
        self, alert_history: AlertHistory
    ) -> None:
        channel = CancellationResistantChannel("discord", delay=1.4)
        dispatcher = AlertDispatcher(
            [channel],
            history=alert_history,
            claim_ttl_seconds=1,
            send_deadline_seconds=0.05,
        )
        assessment = _make_sample_assessment()
        alert = _make_sample_alert()

        first = await dispatcher.dispatch(alert, assessment=assessment)
        try:
            assert first.channel_statuses["discord"] == "ambiguous"
        finally:
            await asyncio.wait_for(dispatcher.join_abandoned_sends(), timeout=3.0)

    @pytest.mark.asyncio
    async def test_claim_survives_lease_expiry_while_resistant_send_runs_check_2_first_disposition_ambiguous(
        self, alert_history: AlertHistory
    ) -> None:
        channel = CancellationResistantChannel("discord", delay=1.4)
        dispatcher = AlertDispatcher(
            [channel],
            history=alert_history,
            claim_ttl_seconds=1,
            send_deadline_seconds=0.05,
        )
        assessment = _make_sample_assessment()
        alert = _make_sample_alert()

        first = await dispatcher.dispatch(alert, assessment=assessment)
        try:
            assert first.disposition == "ambiguous"
        finally:
            await asyncio.wait_for(dispatcher.join_abandoned_sends(), timeout=3.0)

    @pytest.mark.asyncio
    async def test_claim_survives_lease_expiry_while_resistant_send_runs_check_3_dispatcher_abandoned_send_count_1(
        self, alert_history: AlertHistory
    ) -> None:
        channel = CancellationResistantChannel("discord", delay=1.4)
        dispatcher = AlertDispatcher(
            [channel],
            history=alert_history,
            claim_ttl_seconds=1,
            send_deadline_seconds=0.05,
        )
        assessment = _make_sample_assessment()
        alert = _make_sample_alert()

        await dispatcher.dispatch(alert, assessment=assessment)
        try:
            assert dispatcher.abandoned_send_count == 1
        finally:
            await asyncio.wait_for(dispatcher.join_abandoned_sends(), timeout=3.0)

    @pytest.mark.asyncio
    async def test_claim_survives_lease_expiry_while_resistant_send_runs_check_4_channel_calls_1(
        self, alert_history: AlertHistory
    ) -> None:
        channel = CancellationResistantChannel("discord", delay=1.4)
        dispatcher = AlertDispatcher(
            [channel],
            history=alert_history,
            claim_ttl_seconds=1,
            send_deadline_seconds=0.05,
        )
        assessment = _make_sample_assessment()
        alert = _make_sample_alert()

        await dispatcher.dispatch(alert, assessment=assessment)

        # Past the original 1s lease, the zombie send is still running; the guarded
        # claim must still suppress a new dispatch of the same identity.
        await asyncio.sleep(1.1)
        await dispatcher.dispatch(alert, assessment=assessment)

        try:
            assert channel.calls == 1
        finally:
            await asyncio.wait_for(dispatcher.join_abandoned_sends(), timeout=3.0)

    @pytest.mark.asyncio
    async def test_claim_survives_lease_expiry_while_resistant_send_runs_check_5_second_channel_statuses_discord_ambiguous_timeout(
        self, alert_history: AlertHistory
    ) -> None:
        channel = CancellationResistantChannel("discord", delay=1.4)
        dispatcher = AlertDispatcher(
            [channel],
            history=alert_history,
            claim_ttl_seconds=1,
            send_deadline_seconds=0.05,
        )
        assessment = _make_sample_assessment()
        alert = _make_sample_alert()

        await dispatcher.dispatch(alert, assessment=assessment)

        # Past the original 1s lease, the zombie send is still running; the guarded
        # claim must still suppress a new dispatch of the same identity.
        await asyncio.sleep(1.1)
        second = await dispatcher.dispatch(alert, assessment=assessment)

        try:
            assert second.channel_statuses["discord"] == "ambiguous_timeout"
        finally:
            await asyncio.wait_for(dispatcher.join_abandoned_sends(), timeout=3.0)

    @pytest.mark.asyncio
    async def test_claim_survives_lease_expiry_while_resistant_send_runs_check_6_dispatcher_abandoned_send_count_0(
        self, alert_history: AlertHistory
    ) -> None:
        channel = CancellationResistantChannel("discord", delay=1.4)
        dispatcher = AlertDispatcher(
            [channel],
            history=alert_history,
            claim_ttl_seconds=1,
            send_deadline_seconds=0.05,
        )
        assessment = _make_sample_assessment()
        alert = _make_sample_alert()

        await dispatcher.dispatch(alert, assessment=assessment)

        # Past the original 1s lease, the zombie send is still running; the guarded
        # claim must still suppress a new dispatch of the same identity.
        await asyncio.sleep(1.1)
        await dispatcher.dispatch(alert, assessment=assessment)

        await asyncio.wait_for(dispatcher.join_abandoned_sends(), timeout=3.0)
        assert dispatcher.abandoned_send_count == 0

    @pytest.mark.asyncio
    async def test_claim_survives_lease_expiry_while_resistant_send_runs_check_7_channel_completed_sends_1(
        self, alert_history: AlertHistory
    ) -> None:
        channel = CancellationResistantChannel("discord", delay=1.4)
        dispatcher = AlertDispatcher(
            [channel],
            history=alert_history,
            claim_ttl_seconds=1,
            send_deadline_seconds=0.05,
        )
        assessment = _make_sample_assessment()
        alert = _make_sample_alert()

        await dispatcher.dispatch(alert, assessment=assessment)

        # Past the original 1s lease, the zombie send is still running; the guarded
        # claim must still suppress a new dispatch of the same identity.
        await asyncio.sleep(1.1)
        await dispatcher.dispatch(alert, assessment=assessment)

        await asyncio.wait_for(dispatcher.join_abandoned_sends(), timeout=3.0)
        assert channel.completed_sends == 1

    @pytest.mark.asyncio
    async def test_claim_survives_lease_expiry_while_resistant_send_runs_check_8_await_fake_redis_exists_dedup_key_0(
        self, fake_redis: FakeAsyncRedis, alert_history: AlertHistory
    ) -> None:
        channel = CancellationResistantChannel("discord", delay=1.4)
        dispatcher = AlertDispatcher(
            [channel],
            history=alert_history,
            claim_ttl_seconds=1,
            send_deadline_seconds=0.05,
        )
        assessment = _make_sample_assessment()
        alert = _make_sample_alert()

        await dispatcher.dispatch(alert, assessment=assessment)

        # Past the original 1s lease, the zombie send is still running; the guarded
        # claim must still suppress a new dispatch of the same identity.
        await asyncio.sleep(1.1)
        await dispatcher.dispatch(alert, assessment=assessment)

        await asyncio.wait_for(dispatcher.join_abandoned_sends(), timeout=3.0)
        # The late success is never recorded as a confirmed delivery; the identity
        # keeps only the ambiguity window.
        dedup_key = alert_history.get_channel_dedup_key(
            "discord", assessment.wallet_address, assessment.market_id
        )
        alert_history.get_channel_ambiguous_key(
            "discord", assessment.wallet_address, assessment.market_id
        )
        assert await fake_redis.exists(dedup_key) == 0

    @pytest.mark.asyncio
    async def test_claim_survives_lease_expiry_while_resistant_send_runs_check_9_await_fake_redis_exists_ambiguous_key_1(
        self, fake_redis: FakeAsyncRedis, alert_history: AlertHistory
    ) -> None:
        channel = CancellationResistantChannel("discord", delay=1.4)
        dispatcher = AlertDispatcher(
            [channel],
            history=alert_history,
            claim_ttl_seconds=1,
            send_deadline_seconds=0.05,
        )
        assessment = _make_sample_assessment()
        alert = _make_sample_alert()

        await dispatcher.dispatch(alert, assessment=assessment)

        # Past the original 1s lease, the zombie send is still running; the guarded
        # claim must still suppress a new dispatch of the same identity.
        await asyncio.sleep(1.1)
        await dispatcher.dispatch(alert, assessment=assessment)

        await asyncio.wait_for(dispatcher.join_abandoned_sends(), timeout=3.0)
        # The late success is never recorded as a confirmed delivery; the identity
        # keeps only the ambiguity window.
        alert_history.get_channel_dedup_key(
            "discord", assessment.wallet_address, assessment.market_id
        )
        ambiguous_key = alert_history.get_channel_ambiguous_key(
            "discord", assessment.wallet_address, assessment.market_id
        )
        assert await fake_redis.exists(ambiguous_key) == 1

    @pytest.mark.asyncio
    async def test_late_return_after_deadline_is_classified_ambiguous_check_1_result_channel_statuses_discord_ambiguous(
        self, alert_history: AlertHistory
    ) -> None:
        channel = CancellationResistantChannel("discord", delay=0.4)
        dispatcher = AlertDispatcher(
            [channel],
            history=alert_history,
            claim_ttl_seconds=2,
            send_deadline_seconds=0.05,
        )
        assessment = _make_sample_assessment()

        result = await dispatcher.dispatch(_make_sample_alert(), assessment=assessment)

        try:
            assert result.channel_statuses["discord"] == "ambiguous"
        finally:
            await asyncio.wait_for(dispatcher.join_abandoned_sends(), timeout=2.0)

    @pytest.mark.asyncio
    async def test_late_return_after_deadline_is_classified_ambiguous_check_2_result_all_succeeded_is_false(
        self, alert_history: AlertHistory
    ) -> None:
        channel = CancellationResistantChannel("discord", delay=0.4)
        dispatcher = AlertDispatcher(
            [channel],
            history=alert_history,
            claim_ttl_seconds=2,
            send_deadline_seconds=0.05,
        )
        assessment = _make_sample_assessment()

        result = await dispatcher.dispatch(_make_sample_alert(), assessment=assessment)

        try:
            assert result.all_succeeded is False
        finally:
            await asyncio.wait_for(dispatcher.join_abandoned_sends(), timeout=2.0)

    @pytest.mark.asyncio
    async def test_late_return_after_deadline_is_classified_ambiguous_check_3_elapsed_0_3(
        self, alert_history: AlertHistory
    ) -> None:
        channel = CancellationResistantChannel("discord", delay=0.4)
        dispatcher = AlertDispatcher(
            [channel],
            history=alert_history,
            claim_ttl_seconds=2,
            send_deadline_seconds=0.05,
        )
        assessment = _make_sample_assessment()

        loop = asyncio.get_running_loop()
        started = loop.time()
        await dispatcher.dispatch(_make_sample_alert(), assessment=assessment)
        elapsed = loop.time() - started

        try:
            assert elapsed < 0.3, "dispatch must return at the logical deadline"
        finally:
            await asyncio.wait_for(dispatcher.join_abandoned_sends(), timeout=2.0)

    @pytest.mark.asyncio
    async def test_late_return_after_deadline_is_classified_ambiguous_check_4_channel_completed_sends_1(
        self, alert_history: AlertHistory
    ) -> None:
        channel = CancellationResistantChannel("discord", delay=0.4)
        dispatcher = AlertDispatcher(
            [channel],
            history=alert_history,
            claim_ttl_seconds=2,
            send_deadline_seconds=0.05,
        )
        assessment = _make_sample_assessment()

        await dispatcher.dispatch(_make_sample_alert(), assessment=assessment)

        await asyncio.wait_for(dispatcher.join_abandoned_sends(), timeout=2.0)
        assert channel.completed_sends == 1


class TestClaimRenewal:
    """The compare-and-expire claim renewal used by the abandoned-send guard."""

    @pytest.mark.asyncio
    async def test_extend_renews_only_the_owned_claim_check_1_token_is_not_none(
        self, alert_history: AlertHistory
    ) -> None:
        token = await alert_history.claim_channel_send("discord", "0xW", "0xM", ttl=2)
        assert token is not None

    @pytest.mark.asyncio
    async def test_extend_renews_only_the_owned_claim_check_2_renewed_is_true(
        self, alert_history: AlertHistory
    ) -> None:
        token = _required_token(
            await alert_history.claim_channel_send("discord", "0xW", "0xM", ttl=2)
        )

        renewed = await alert_history.extend_channel_claim("discord", "0xW", "0xM", token, ttl=60)

        assert renewed is True

    @pytest.mark.asyncio
    async def test_extend_renews_only_the_owned_claim_check_3_await_fake_redis_ttl_key_2(
        self, fake_redis: FakeAsyncRedis, alert_history: AlertHistory
    ) -> None:
        token = _required_token(
            await alert_history.claim_channel_send("discord", "0xW", "0xM", ttl=2)
        )

        await alert_history.extend_channel_claim("discord", "0xW", "0xM", token, ttl=60)

        key = alert_history.get_channel_ambiguous_key("discord", "0xW", "0xM")
        assert await fake_redis.ttl(key) > 2

    @pytest.mark.asyncio
    async def test_extend_refuses_a_foreign_claim_check_1_token_is_not_none(
        self, alert_history: AlertHistory
    ) -> None:
        token = await alert_history.claim_channel_send("discord", "0xW", "0xM", ttl=60)
        assert token is not None

    @pytest.mark.asyncio
    async def test_extend_refuses_a_foreign_claim_check_2_renewed_is_false(
        self, alert_history: AlertHistory
    ) -> None:
        await alert_history.claim_channel_send("discord", "0xW", "0xM", ttl=60)

        renewed = await alert_history.extend_channel_claim(
            "discord", "0xW", "0xM", "not-the-owner", ttl=600
        )

        assert renewed is False

    @pytest.mark.asyncio
    async def test_extend_refuses_a_foreign_claim_check_3_await_fake_redis_ttl_key_60(
        self, fake_redis: FakeAsyncRedis, alert_history: AlertHistory
    ) -> None:
        await alert_history.claim_channel_send("discord", "0xW", "0xM", ttl=60)

        await alert_history.extend_channel_claim("discord", "0xW", "0xM", "not-the-owner", ttl=600)

        key = alert_history.get_channel_ambiguous_key("discord", "0xW", "0xM")
        assert await fake_redis.ttl(key) <= 60

    @pytest.mark.asyncio
    async def test_extend_refuses_an_expired_claim_check_1_token_is_not_none(
        self, alert_history: AlertHistory
    ) -> None:
        token = await alert_history.claim_channel_send("discord", "0xW", "0xM", ttl=1)
        assert token is not None

    @pytest.mark.asyncio
    async def test_extend_refuses_an_expired_claim_check_2_await_alert_history_extend_channel_claim_discord_0xw_0xm_token_is(
        self, alert_history: AlertHistory
    ) -> None:
        token = _required_token(
            await alert_history.claim_channel_send("discord", "0xW", "0xM", ttl=1)
        )
        await asyncio.sleep(1.1)

        assert await alert_history.extend_channel_claim("discord", "0xW", "0xM", token) is False


class TestSuppressedAmbiguousClassification:
    """A suppressed-unknown channel must never count as a confirmed delivery (FR-018)."""

    @pytest.mark.asyncio
    async def test_delivered_with_suppressed_ambiguous_channel_is_partial_failure_check_1_result_channel_statuses_discord_delivered_telegram_ambiguous_time(
        self, alert_history: AlertHistory
    ) -> None:
        discord = FakeChannel("discord")
        telegram = FakeChannel("telegram")
        dispatcher = AlertDispatcher([discord, telegram], history=alert_history)
        assessment = _make_sample_assessment()
        await alert_history.record_channel_ambiguous(
            "telegram", assessment.wallet_address, assessment.market_id
        )

        result = await dispatcher.dispatch(_make_sample_alert(), assessment=assessment)

        assert result.channel_statuses == {
            "discord": "delivered",
            "telegram": "ambiguous_timeout",
        }

    @pytest.mark.asyncio
    async def test_delivered_with_suppressed_ambiguous_channel_is_partial_failure_check_2_result_disposition_partial_failure(
        self, alert_history: AlertHistory
    ) -> None:
        discord = FakeChannel("discord")
        telegram = FakeChannel("telegram")
        dispatcher = AlertDispatcher([discord, telegram], history=alert_history)
        assessment = _make_sample_assessment()
        await alert_history.record_channel_ambiguous(
            "telegram", assessment.wallet_address, assessment.market_id
        )

        result = await dispatcher.dispatch(_make_sample_alert(), assessment=assessment)

        assert result.disposition == "partial_failure"

    @pytest.mark.asyncio
    async def test_delivered_with_suppressed_ambiguous_channel_is_partial_failure_check_3_result_all_succeeded_is_false(
        self, alert_history: AlertHistory
    ) -> None:
        discord = FakeChannel("discord")
        telegram = FakeChannel("telegram")
        dispatcher = AlertDispatcher([discord, telegram], history=alert_history)
        assessment = _make_sample_assessment()
        await alert_history.record_channel_ambiguous(
            "telegram", assessment.wallet_address, assessment.market_id
        )

        result = await dispatcher.dispatch(_make_sample_alert(), assessment=assessment)

        assert result.all_succeeded is False

    @pytest.mark.asyncio
    async def test_delivered_with_suppressed_ambiguous_channel_is_partial_failure_check_4_result_failure_count_1(
        self, alert_history: AlertHistory
    ) -> None:
        discord = FakeChannel("discord")
        telegram = FakeChannel("telegram")
        dispatcher = AlertDispatcher([discord, telegram], history=alert_history)
        assessment = _make_sample_assessment()
        await alert_history.record_channel_ambiguous(
            "telegram", assessment.wallet_address, assessment.market_id
        )

        result = await dispatcher.dispatch(_make_sample_alert(), assessment=assessment)

        assert result.failure_count == 1

    @pytest.mark.asyncio
    async def test_duplicate_with_suppressed_ambiguous_channel_is_ambiguous_check_1_result_channel_statuses_discord_duplicate_telegram_ambiguous_time(
        self, alert_history: AlertHistory
    ) -> None:
        discord = FakeChannel("discord")
        telegram = FakeChannel("telegram")
        dispatcher = AlertDispatcher([discord, telegram], history=alert_history)
        assessment = _make_sample_assessment()
        await alert_history.record_channel_delivery(
            "discord", assessment.wallet_address, assessment.market_id
        )
        await alert_history.record_channel_ambiguous(
            "telegram", assessment.wallet_address, assessment.market_id
        )

        result = await dispatcher.dispatch(_make_sample_alert(), assessment=assessment)

        assert result.channel_statuses == {
            "discord": "duplicate",
            "telegram": "ambiguous_timeout",
        }

    @pytest.mark.asyncio
    async def test_duplicate_with_suppressed_ambiguous_channel_is_ambiguous_check_2_result_disposition_ambiguous(
        self, alert_history: AlertHistory
    ) -> None:
        discord = FakeChannel("discord")
        telegram = FakeChannel("telegram")
        dispatcher = AlertDispatcher([discord, telegram], history=alert_history)
        assessment = _make_sample_assessment()
        await alert_history.record_channel_delivery(
            "discord", assessment.wallet_address, assessment.market_id
        )
        await alert_history.record_channel_ambiguous(
            "telegram", assessment.wallet_address, assessment.market_id
        )

        result = await dispatcher.dispatch(_make_sample_alert(), assessment=assessment)

        assert result.disposition == "ambiguous"

    @pytest.mark.asyncio
    async def test_duplicate_with_suppressed_ambiguous_channel_is_ambiguous_check_3_len_discord_calls_0(
        self, alert_history: AlertHistory
    ) -> None:
        discord = FakeChannel("discord")
        telegram = FakeChannel("telegram")
        dispatcher = AlertDispatcher([discord, telegram], history=alert_history)
        assessment = _make_sample_assessment()
        await alert_history.record_channel_delivery(
            "discord", assessment.wallet_address, assessment.market_id
        )
        await alert_history.record_channel_ambiguous(
            "telegram", assessment.wallet_address, assessment.market_id
        )

        await dispatcher.dispatch(_make_sample_alert(), assessment=assessment)

        assert len(discord.calls) == 0

    @pytest.mark.asyncio
    async def test_duplicate_with_suppressed_ambiguous_channel_is_ambiguous_check_4_len_telegram_calls_0(
        self, alert_history: AlertHistory
    ) -> None:
        discord = FakeChannel("discord")
        telegram = FakeChannel("telegram")
        dispatcher = AlertDispatcher([discord, telegram], history=alert_history)
        assessment = _make_sample_assessment()
        await alert_history.record_channel_delivery(
            "discord", assessment.wallet_address, assessment.market_id
        )
        await alert_history.record_channel_ambiguous(
            "telegram", assessment.wallet_address, assessment.market_id
        )

        await dispatcher.dispatch(_make_sample_alert(), assessment=assessment)

        assert len(telegram.calls) == 0
