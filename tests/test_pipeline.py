"""Tests for the main pipeline orchestrator."""

from __future__ import annotations

import asyncio
import logging
import threading
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import TypeVar

import aiohttp
import pytest
from fakeredis import FakeAsyncRedis
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from polymarket_insider_tracker.alerter.formatter import AlertFormatter
from polymarket_insider_tracker.alerter.models import FormattedAlert
from polymarket_insider_tracker.config import Settings
from polymarket_insider_tracker.detector.models import RiskAssessment
from polymarket_insider_tracker.ingestor.health import ComponentStatus
from polymarket_insider_tracker.ingestor.metadata_sync import SyncState
from polymarket_insider_tracker.ingestor.models import MarketMetadata, TradeEvent
from polymarket_insider_tracker.ingestor.trade_poller import IngestionState
from polymarket_insider_tracker.pipeline import Pipeline, PipelineState
from polymarket_insider_tracker.pipeline_components import build_alert_channels
from polymarket_insider_tracker.profiler.models import WalletProfile
from polymarket_insider_tracker.storage.database import DatabaseManager
from polymarket_insider_tracker.terminal_errors import (
    DEFAULT_TERMINAL_WORKER,
    record_terminal_failure,
)
from tests.fakes import (
    FailingDetector,
    FakeAlertChannel,
    FakeClock,
    FakeEth,
    FakeV2TradesServer,
    Substitutes,
    WiredPipeline,
    ingestion_component,
    make_test_settings,
    publish_after_first_poll,
    run_until,
    stubbed_pipeline,
    trade_row,
    v2_row,
    wire_pipeline,
)
from tests.integration._journey_harness import (
    make_sample_trade_event,
    market_for_trade,
    persisted_assessments,
    pipeline_row,
    running_pipeline,
    seeded_server,
    stamped_volume_market,
    wire_journey_pipeline,
)

POLL_START = 1_788_983_720.0

T = TypeVar("T")


def _required(value: T | None) -> T:
    if value is None:
        raise ValueError("Expected configured pipeline component")
    return value


@pytest.fixture
def test_settings() -> Settings:
    """Create concrete test settings."""
    return make_test_settings()


@pytest.fixture
def sample_trade_event() -> TradeEvent:
    """Create a sample trade event for testing."""
    return make_sample_trade_event()


@pytest.fixture
def sample_wallet_profile() -> WalletProfile:
    """Create a sample wallet profile for testing."""
    return WalletProfile(
        address="0x" + "b" * 40,
        nonce=2,
        first_seen=datetime.now(UTC),
        age_hours=1.5,
        is_fresh=True,
        total_tx_count=2,
        matic_balance=Decimal("100"),
        usdc_balance=Decimal("5000"),
        fresh_threshold=5,
    )


@pytest.fixture
def niche_market(sample_trade_event: TradeEvent) -> MarketMetadata:
    """A science market with a fresh stamped $10,000 volume (T021): size-only score 0.450."""
    return stamped_volume_market(sample_trade_event)


@pytest.fixture
def mainstream_market(sample_trade_event: TradeEvent) -> MarketMetadata:
    """A politics market with unknown volume, which never produces a size signal."""
    return market_for_trade(sample_trade_event, "politics")


class TestPipelineState:
    """Tests for pipeline state management."""

    def test_initial_state_is_stopped(self, test_settings: Settings) -> None:
        """Pipeline should start in stopped state."""
        # Arrange
        pipeline = Pipeline(test_settings)

        # Act
        state = pipeline.state

        # Assert
        assert state == PipelineState.STOPPED

    async def test_is_running_property_check_1(
        self, fake_redis: FakeAsyncRedis, unused_tcp_port: int
    ) -> None:
        """is_running property should reflect state."""
        # Arrange
        pipeline = await wire_pipeline(
            make_test_settings(health_port=unused_tcp_port), redis=fake_redis, eth=FakeEth()
        )

        # Act
        is_running = pipeline.is_running

        # Assert
        assert not is_running

    async def test_is_running_property_check_2(
        self, fake_redis: FakeAsyncRedis, unused_tcp_port: int
    ) -> None:
        """is_running property should reflect state."""
        # Arrange
        pipeline = await wire_pipeline(
            make_test_settings(health_port=unused_tcp_port), redis=fake_redis, eth=FakeEth()
        )

        # Act
        await pipeline.start()
        try:
            # Assert
            assert pipeline.is_running
        finally:
            await pipeline.stop()

    async def test_is_running_property_check_3(
        self, fake_redis: FakeAsyncRedis, unused_tcp_port: int
    ) -> None:
        """is_running property should reflect state."""
        # Arrange
        pipeline = await wire_pipeline(
            make_test_settings(health_port=unused_tcp_port), redis=fake_redis, eth=FakeEth()
        )

        # Act
        await pipeline.start()
        try:
            pass
        finally:
            await pipeline.stop()
        # Assert
        assert not pipeline.is_running


class TestPipelineStats:
    """Tests for pipeline statistics."""

    @pytest.mark.parametrize(
        ("field", "expected"),
        [
            ("trades_processed", 0),
            ("signals_generated", 0),
            ("alerts_sent", 0),
            ("errors", 0),
        ],
    )
    def test_initial_stats(self, test_settings: Settings, field: str, expected: int) -> None:
        """Pipeline should have zero stats initially."""
        # Arrange
        pipeline = Pipeline(test_settings)

        # Act
        stats = pipeline.stats

        # Assert
        assert getattr(stats, field) == expected

    def test_initial_start_time(self, test_settings: Settings) -> None:
        # Arrange
        pipeline = Pipeline(test_settings)

        # Act
        stats = pipeline.stats

        # Assert
        assert stats.started_at is None


class TestPipelineInitialization:
    """Tests for pipeline initialization."""

    @pytest.mark.parametrize("enabled", [True, False])
    def test_dry_run_from_settings(self, enabled: bool) -> None:
        """Pipeline should use dry_run from settings by default."""
        # Arrange
        settings = make_test_settings(dry_run=enabled)

        # Act
        pipeline = Pipeline(settings)

        # Assert
        assert pipeline.dry_run is enabled

    def test_dry_run_override(self) -> None:
        """Pipeline should allow overriding dry_run."""
        # Arrange
        settings = make_test_settings(dry_run=False)

        # Act
        pipeline = Pipeline(settings, dry_run=True)

        # Assert
        assert pipeline.dry_run is True

    @pytest.mark.parametrize(
        ("field", "expected"), [("alert_threshold", 0.4), ("persist_assessments", False)]
    )
    def test_settings_helper_applies_detector_options(self, field: str, expected: object) -> None:
        """The test settings helper must really change the aliased detector fields."""
        # Arrange
        settings = make_test_settings(alert_threshold=0.4, persist_assessments=False)

        # Act
        value = getattr(settings.detector, field)

        # Assert
        assert (value is False) if field == "persist_assessments" else (value == expected)

    def test_settings_helper_ignores_environment_and_dotenv_check_1(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        # Arrange
        expected = make_test_settings().model_dump()
        overrides = {
            "DATABASE_URL": "postgresql+psycopg://other:synthetic@untrusted.invalid/db",
            "REDIS_URL": "redis://untrusted.invalid:6379",
            "POLYGON_RPC_URL": "https://untrusted.invalid",
            "POLYGON_FALLBACK_RPC_URL": "https://fallback.invalid",
            "POLYMARKET_WS_URL": "wss://untrusted.invalid",
            "POLYMARKET_API_KEY": "synthetic-api-key",
            "DISCORD_WEBHOOK_URL": "https://untrusted.invalid/webhook",
            "TELEGRAM_BOT_TOKEN": "synthetic-bot-token",
            "TELEGRAM_CHAT_ID": "synthetic-chat",
            "DETECTOR_ALERT_THRESHOLD": "0.1",
            "DETECTOR_DEDUP_WINDOW_SECONDS": "17",
            "DETECTOR_PERSIST_ASSESSMENTS": "false",
            "LOG_LEVEL": "ERROR",
            "HEALTH_PORT": "9090",
            "DRY_RUN": "true",
        }
        for name, value in overrides.items():
            monkeypatch.setenv(name, value)
        monkeypatch.chdir(tmp_path)
        (tmp_path / ".env").write_text("REDIS_URL=redis://dotenv.invalid:6379\n")

        # Act
        settings = make_test_settings()

        # Assert
        assert settings.model_dump() == expected

    def test_settings_helper_ignores_environment_and_dotenv_check_2(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        # Arrange
        _expected = make_test_settings().model_dump()
        overrides = {
            "DATABASE_URL": "postgresql+psycopg://other:synthetic@untrusted.invalid/db",
            "REDIS_URL": "redis://untrusted.invalid:6379",
            "POLYGON_RPC_URL": "https://untrusted.invalid",
            "POLYGON_FALLBACK_RPC_URL": "https://fallback.invalid",
            "POLYMARKET_WS_URL": "wss://untrusted.invalid",
            "POLYMARKET_API_KEY": "synthetic-api-key",
            "DISCORD_WEBHOOK_URL": "https://untrusted.invalid/webhook",
            "TELEGRAM_BOT_TOKEN": "synthetic-bot-token",
            "TELEGRAM_CHAT_ID": "synthetic-chat",
            "DETECTOR_ALERT_THRESHOLD": "0.1",
            "DETECTOR_DEDUP_WINDOW_SECONDS": "17",
            "DETECTOR_PERSIST_ASSESSMENTS": "false",
            "LOG_LEVEL": "ERROR",
            "HEALTH_PORT": "9090",
            "DRY_RUN": "true",
        }
        for name, value in overrides.items():
            monkeypatch.setenv(name, value)
        monkeypatch.chdir(tmp_path)
        (tmp_path / ".env").write_text("REDIS_URL=redis://dotenv.invalid:6379\n")

        # Act
        settings = make_test_settings()

        # Assert
        assert settings.discord.enabled is False

    def test_settings_helper_ignores_environment_and_dotenv_check_3(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        # Arrange
        _expected = make_test_settings().model_dump()
        overrides = {
            "DATABASE_URL": "postgresql+psycopg://other:synthetic@untrusted.invalid/db",
            "REDIS_URL": "redis://untrusted.invalid:6379",
            "POLYGON_RPC_URL": "https://untrusted.invalid",
            "POLYGON_FALLBACK_RPC_URL": "https://fallback.invalid",
            "POLYMARKET_WS_URL": "wss://untrusted.invalid",
            "POLYMARKET_API_KEY": "synthetic-api-key",
            "DISCORD_WEBHOOK_URL": "https://untrusted.invalid/webhook",
            "TELEGRAM_BOT_TOKEN": "synthetic-bot-token",
            "TELEGRAM_CHAT_ID": "synthetic-chat",
            "DETECTOR_ALERT_THRESHOLD": "0.1",
            "DETECTOR_DEDUP_WINDOW_SECONDS": "17",
            "DETECTOR_PERSIST_ASSESSMENTS": "false",
            "LOG_LEVEL": "ERROR",
            "HEALTH_PORT": "9090",
            "DRY_RUN": "true",
        }
        for name, value in overrides.items():
            monkeypatch.setenv(name, value)
        monkeypatch.chdir(tmp_path)
        (tmp_path / ".env").write_text("REDIS_URL=redis://dotenv.invalid:6379\n")

        # Act
        settings = make_test_settings()

        # Assert
        assert settings.telegram.enabled is False

    @pytest.mark.parametrize("check", ["settings", "dry_run"])
    def test_uses_get_settings_when_none_provided(
        self, monkeypatch: pytest.MonkeyPatch, check: str
    ) -> None:
        """Pipeline should load settings through get_settings when none are provided."""
        # Arrange
        loaded = make_test_settings(dry_run=True)
        monkeypatch.setattr("polymarket_insider_tracker.pipeline.get_settings", lambda: loaded)

        # Act
        pipeline = Pipeline()

        # Assert
        assert (pipeline.settings is loaded) if check == "settings" else (pipeline.dry_run is True)


class TestBuildAlertChannels:
    """Tests for alert channel building."""

    def test_no_channels_when_none_enabled(self) -> None:
        """Should return empty list when no channels enabled."""
        # Arrange
        settings = make_test_settings(discord_enabled=False, telegram_enabled=False)

        # Act
        channels = build_alert_channels(settings)

        # Assert
        assert channels == []

    @pytest.mark.parametrize("check", ["count", "name"])
    def test_discord_channel_when_enabled(self, check: str) -> None:
        """Should add Discord channel when enabled."""
        # Arrange
        settings = make_test_settings(
            discord_enabled=True,
            discord_webhook_url="https://discord.com/webhook",
        )
        # Act
        channels = build_alert_channels(settings)

        # Assert
        assert (len(channels) == 1) if check == "count" else (channels[0].name == "discord")

    @pytest.mark.parametrize("check", ["count", "name"])
    def test_telegram_channel_when_enabled(self, check: str) -> None:
        """Should add Telegram channel when enabled."""
        # Arrange
        settings = make_test_settings(
            telegram_enabled=True,
            telegram_bot_token="bot_token",
            telegram_chat_id="chat_123",
        )
        # Act
        channels = build_alert_channels(settings)

        # Assert
        assert (len(channels) == 1) if check == "count" else (channels[0].name == "telegram")

    def test_both_channels_when_both_enabled(self) -> None:
        """Should add both channels when both enabled."""
        # Arrange
        settings = make_test_settings(
            discord_enabled=True,
            discord_webhook_url="https://discord.com/webhook",
            telegram_enabled=True,
            telegram_bot_token="bot_token",
            telegram_chat_id="chat_123",
        )
        # Act
        channels = build_alert_channels(settings)

        # Assert
        assert len(channels) == 2


def _failing_detectors() -> Substitutes:
    """Both detectors fail their evaluation."""
    return Substitutes(
        fresh_detector=FailingDetector(RuntimeError("polygon rpc down")),
        size_detector=FailingDetector(RuntimeError("metadata down")),
    )


class TestOnTrade:
    """Tests for trade event processing through real detectors."""

    async def test_on_trade_increments_stats_check_1(
        self,
        test_settings: Settings,
        fake_redis: FakeAsyncRedis,
        sample_trade_event: TradeEvent,
        mainstream_market: MarketMetadata,
    ) -> None:
        """A trade from an established wallet in a mainstream market yields no signal."""
        # Arrange
        pipeline = await wire_pipeline(
            test_settings,
            redis=fake_redis,
            eth=FakeEth(transaction_count=100),
            market=mainstream_market,
        )

        # Act
        await pipeline.process_trade(sample_trade_event)

        # Assert
        assert pipeline.stats.trades_processed == 1

    async def test_on_trade_increments_stats_check_2(
        self,
        test_settings: Settings,
        fake_redis: FakeAsyncRedis,
        sample_trade_event: TradeEvent,
        mainstream_market: MarketMetadata,
    ) -> None:
        """A trade from an established wallet in a mainstream market yields no signal."""
        # Arrange
        pipeline = await wire_pipeline(
            test_settings,
            redis=fake_redis,
            eth=FakeEth(transaction_count=100),
            market=mainstream_market,
        )

        # Act
        await pipeline.process_trade(sample_trade_event)

        # Assert
        assert pipeline.stats.last_trade_time is not None

    async def test_on_trade_increments_stats_check_3(
        self,
        test_settings: Settings,
        fake_redis: FakeAsyncRedis,
        sample_trade_event: TradeEvent,
        mainstream_market: MarketMetadata,
    ) -> None:
        """A trade from an established wallet in a mainstream market yields no signal."""
        # Arrange
        pipeline = await wire_pipeline(
            test_settings,
            redis=fake_redis,
            eth=FakeEth(transaction_count=100),
            market=mainstream_market,
        )

        # Act
        await pipeline.process_trade(sample_trade_event)

        # Assert
        assert pipeline.stats.signals_generated == 0

    async def test_on_trade_increments_stats_check_4(
        self,
        test_settings: Settings,
        fake_redis: FakeAsyncRedis,
        sample_trade_event: TradeEvent,
        mainstream_market: MarketMetadata,
    ) -> None:
        """A trade from an established wallet in a mainstream market yields no signal."""
        # Arrange
        pipeline = await wire_pipeline(
            test_settings,
            redis=fake_redis,
            eth=FakeEth(transaction_count=100),
            market=mainstream_market,
        )

        # Act
        await pipeline.process_trade(sample_trade_event)

        # Assert
        assert pipeline.stats.errors == 0

    async def test_on_trade_runs_detectors_in_parallel_check_1(
        self, test_settings: Settings, fake_redis: FakeAsyncRedis, sample_trade_event: TradeEvent
    ) -> None:
        """Both detectors must be in flight at once; sequential execution would deadlock."""
        # Arrange
        pipeline = await wire_pipeline(
            test_settings,
            redis=fake_redis,
            eth=FakeEth(),
            substitutes=Substitutes(detectors_together=True),
        )

        # Act
        await asyncio.wait_for(pipeline.process_trade(sample_trade_event), timeout=1.0)

        # Assert
        assert pipeline.stats.trades_processed == 1

    async def test_on_trade_runs_detectors_in_parallel_check_2(
        self, test_settings: Settings, fake_redis: FakeAsyncRedis, sample_trade_event: TradeEvent
    ) -> None:
        """Both detectors must be in flight at once; sequential execution would deadlock."""
        # Arrange
        pipeline = await wire_pipeline(
            test_settings,
            redis=fake_redis,
            eth=FakeEth(),
            substitutes=Substitutes(detectors_together=True),
        )

        # Act
        await asyncio.wait_for(pipeline.process_trade(sample_trade_event), timeout=1.0)

        # Assert
        assert pipeline.stats.errors == 0

    async def test_on_trade_counts_detector_error_and_still_scores_other_signal_check_1(
        self,
        test_settings: Settings,
        fake_redis: FakeAsyncRedis,
        sample_trade_event: TradeEvent,
        niche_market: MarketMetadata,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """A failing detector is counted and exposed while the other signal still scores."""
        # Arrange
        pipeline = await wire_pipeline(
            test_settings,
            redis=fake_redis,
            eth=FakeEth(),
            market=niche_market,
            substitutes=Substitutes(fresh_detector=FailingDetector(RuntimeError("Detector error"))),
        )

        # Act
        with caplog.at_level(logging.WARNING):
            await pipeline.process_trade(sample_trade_event)

        # Assert
        assert "fresh wallet detection failed" in caplog.text

    async def test_on_trade_counts_detector_error_and_still_scores_other_signal_check_2(
        self,
        test_settings: Settings,
        fake_redis: FakeAsyncRedis,
        sample_trade_event: TradeEvent,
        niche_market: MarketMetadata,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """A failing detector is counted and exposed while the other signal still scores."""
        # Arrange
        pipeline = await wire_pipeline(
            test_settings,
            redis=fake_redis,
            eth=FakeEth(),
            market=niche_market,
            substitutes=Substitutes(fresh_detector=FailingDetector(RuntimeError("Detector error"))),
        )

        # Act
        with caplog.at_level(logging.WARNING):
            await pipeline.process_trade(sample_trade_event)

        # Assert
        assert pipeline.stats.trades_processed == 1

    async def test_on_trade_counts_detector_error_and_still_scores_other_signal_check_3(
        self,
        test_settings: Settings,
        fake_redis: FakeAsyncRedis,
        sample_trade_event: TradeEvent,
        niche_market: MarketMetadata,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """A failing detector is counted and exposed while the other signal still scores."""
        # Arrange
        pipeline = await wire_pipeline(
            test_settings,
            redis=fake_redis,
            eth=FakeEth(),
            market=niche_market,
            substitutes=Substitutes(fresh_detector=FailingDetector(RuntimeError("Detector error"))),
        )

        # Act
        with caplog.at_level(logging.WARNING):
            await pipeline.process_trade(sample_trade_event)

        # Assert
        assert pipeline.stats.errors == 1

    async def test_on_trade_counts_detector_error_and_still_scores_other_signal_check_4(
        self,
        test_settings: Settings,
        fake_redis: FakeAsyncRedis,
        sample_trade_event: TradeEvent,
        niche_market: MarketMetadata,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """A failing detector is counted and exposed while the other signal still scores."""
        # Arrange
        pipeline = await wire_pipeline(
            test_settings,
            redis=fake_redis,
            eth=FakeEth(),
            market=niche_market,
            substitutes=Substitutes(fresh_detector=FailingDetector(RuntimeError("Detector error"))),
        )

        # Act
        with caplog.at_level(logging.WARNING):
            await pipeline.process_trade(sample_trade_event)

        # Assert
        assert pipeline.stats.last_error is not None

    async def test_on_trade_counts_detector_error_and_still_scores_other_signal_check_5(
        self,
        test_settings: Settings,
        fake_redis: FakeAsyncRedis,
        sample_trade_event: TradeEvent,
        niche_market: MarketMetadata,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """A failing detector is counted and exposed while the other signal still scores."""
        # Arrange
        pipeline = await wire_pipeline(
            test_settings,
            redis=fake_redis,
            eth=FakeEth(),
            market=niche_market,
            substitutes=Substitutes(fresh_detector=FailingDetector(RuntimeError("Detector error"))),
        )

        # Act
        with caplog.at_level(logging.WARNING):
            await pipeline.process_trade(sample_trade_event)

        # Assert
        assert "Detector error" in _required(pipeline.stats.last_error)

    async def test_on_trade_counts_detector_error_and_still_scores_other_signal_check_6(
        self,
        test_settings: Settings,
        fake_redis: FakeAsyncRedis,
        sample_trade_event: TradeEvent,
        niche_market: MarketMetadata,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """A failing detector is counted and exposed while the other signal still scores."""
        # Arrange
        pipeline = await wire_pipeline(
            test_settings,
            redis=fake_redis,
            eth=FakeEth(),
            market=niche_market,
            substitutes=Substitutes(fresh_detector=FailingDetector(RuntimeError("Detector error"))),
        )

        # Act
        with caplog.at_level(logging.WARNING):
            await pipeline.process_trade(sample_trade_event)

        # Assert
        assert pipeline.stats.signals_generated == 1

    async def test_all_detector_failures_persist_skip_disposition_check_1(
        self,
        fake_redis: FakeAsyncRedis,
        db_manager: DatabaseManager,
        async_engine: AsyncEngine,
        sample_trade_event: TradeEvent,
    ) -> None:
        """When every detector fails, the absent evidence is durably explained (US3-3)."""
        # Arrange
        pipeline = await wire_pipeline(
            make_test_settings(),
            redis=fake_redis,
            eth=FakeEth(),
            db_manager=db_manager,
            substitutes=_failing_detectors(),
        )

        # Act
        await pipeline.process_trade(sample_trade_event)

        # Assert
        assert pipeline.stats.errors == 2
        _rows = await persisted_assessments(async_engine)

    async def test_all_detector_failures_persist_skip_disposition_check_2(
        self,
        fake_redis: FakeAsyncRedis,
        db_manager: DatabaseManager,
        async_engine: AsyncEngine,
        sample_trade_event: TradeEvent,
    ) -> None:
        """When every detector fails, the absent evidence is durably explained (US3-3)."""
        # Arrange
        pipeline = await wire_pipeline(
            make_test_settings(),
            redis=fake_redis,
            eth=FakeEth(),
            db_manager=db_manager,
            substitutes=_failing_detectors(),
        )

        # Act
        await pipeline.process_trade(sample_trade_event)

        # Assert
        assert pipeline.stats.last_error is not None
        _rows = await persisted_assessments(async_engine)

    async def test_all_detector_failures_persist_skip_disposition_check_3(
        self,
        fake_redis: FakeAsyncRedis,
        db_manager: DatabaseManager,
        async_engine: AsyncEngine,
        sample_trade_event: TradeEvent,
    ) -> None:
        """When every detector fails, the absent evidence is durably explained (US3-3)."""
        # Arrange
        pipeline = await wire_pipeline(
            make_test_settings(),
            redis=fake_redis,
            eth=FakeEth(),
            db_manager=db_manager,
            substitutes=_failing_detectors(),
        )

        # Act
        await pipeline.process_trade(sample_trade_event)

        # Assert
        rows = await persisted_assessments(async_engine)
        assert len(rows) == 1

    async def test_all_detector_failures_persist_skip_disposition_check_4(
        self,
        fake_redis: FakeAsyncRedis,
        db_manager: DatabaseManager,
        async_engine: AsyncEngine,
        sample_trade_event: TradeEvent,
    ) -> None:
        """When every detector fails, the absent evidence is durably explained (US3-3)."""
        # Arrange
        pipeline = await wire_pipeline(
            make_test_settings(),
            redis=fake_redis,
            eth=FakeEth(),
            db_manager=db_manager,
            substitutes=_failing_detectors(),
        )

        # Act
        await pipeline.process_trade(sample_trade_event)

        # Assert
        rows = await persisted_assessments(async_engine)
        assert rows[0].delivery_disposition == "detector_failure"

    async def test_all_detector_failures_persist_skip_disposition_check_5(
        self,
        fake_redis: FakeAsyncRedis,
        db_manager: DatabaseManager,
        async_engine: AsyncEngine,
        sample_trade_event: TradeEvent,
    ) -> None:
        """When every detector fails, the absent evidence is durably explained (US3-3)."""
        # Arrange
        pipeline = await wire_pipeline(
            make_test_settings(),
            redis=fake_redis,
            eth=FakeEth(),
            db_manager=db_manager,
            substitutes=_failing_detectors(),
        )

        # Act
        await pipeline.process_trade(sample_trade_event)

        # Assert
        rows = await persisted_assessments(async_engine)
        assert rows[0].should_alert is False

    async def test_all_detector_failures_persist_skip_disposition_check_6(
        self,
        fake_redis: FakeAsyncRedis,
        db_manager: DatabaseManager,
        async_engine: AsyncEngine,
        sample_trade_event: TradeEvent,
    ) -> None:
        """When every detector fails, the absent evidence is durably explained (US3-3)."""
        # Arrange
        pipeline = await wire_pipeline(
            make_test_settings(),
            redis=fake_redis,
            eth=FakeEth(),
            db_manager=db_manager,
            substitutes=_failing_detectors(),
        )

        # Act
        await pipeline.process_trade(sample_trade_event)

        # Assert
        rows = await persisted_assessments(async_engine)
        assert rows[0].signals_triggered == 0

    async def test_all_detector_failures_persist_skip_disposition_check_7(
        self,
        fake_redis: FakeAsyncRedis,
        db_manager: DatabaseManager,
        async_engine: AsyncEngine,
        sample_trade_event: TradeEvent,
    ) -> None:
        """When every detector fails, the absent evidence is durably explained (US3-3)."""
        # Arrange
        pipeline = await wire_pipeline(
            make_test_settings(),
            redis=fake_redis,
            eth=FakeEth(),
            db_manager=db_manager,
            substitutes=_failing_detectors(),
        )

        # Act
        await pipeline.process_trade(sample_trade_event)

        # Assert
        rows = await persisted_assessments(async_engine)
        assert rows[0].fresh_wallet_confidence is None

    async def test_all_detector_failures_persist_skip_disposition_check_8(
        self,
        fake_redis: FakeAsyncRedis,
        db_manager: DatabaseManager,
        async_engine: AsyncEngine,
        sample_trade_event: TradeEvent,
    ) -> None:
        """When every detector fails, the absent evidence is durably explained (US3-3)."""
        # Arrange
        pipeline = await wire_pipeline(
            make_test_settings(),
            redis=fake_redis,
            eth=FakeEth(),
            db_manager=db_manager,
            substitutes=_failing_detectors(),
        )

        # Act
        await pipeline.process_trade(sample_trade_event)

        # Assert
        rows = await persisted_assessments(async_engine)
        assert rows[0].size_anomaly_confidence is None

    async def test_detector_failure_skip_not_persisted_when_persistence_disabled_check_1(
        self,
        fake_redis: FakeAsyncRedis,
        db_manager: DatabaseManager,
        sample_trade_event: TradeEvent,
    ) -> None:
        """The skip row honors the persist_assessments switch; the count still happens."""
        # Arrange
        pipeline = await wire_pipeline(
            make_test_settings(persist_assessments=False),
            redis=fake_redis,
            eth=FakeEth(),
            db_manager=db_manager,
            substitutes=_failing_detectors(),
        )

        # Act
        await pipeline.process_trade(sample_trade_event)

        # Assert
        assert pipeline.stats.errors == 2

    async def test_detector_failure_skip_not_persisted_when_persistence_disabled_check_2(
        self,
        fake_redis: FakeAsyncRedis,
        db_manager: DatabaseManager,
        async_engine: AsyncEngine,
        sample_trade_event: TradeEvent,
    ) -> None:
        """The skip row honors the persist_assessments switch; the count still happens."""
        # Arrange
        pipeline = await wire_pipeline(
            make_test_settings(persist_assessments=False),
            redis=fake_redis,
            eth=FakeEth(),
            db_manager=db_manager,
            substitutes=_failing_detectors(),
        )

        # Act
        await pipeline.process_trade(sample_trade_event)

        # Assert
        assert await persisted_assessments(async_engine) == []

    async def test_on_trade_calls_score_and_alert_when_signals_check_1(
        self,
        fake_redis: FakeAsyncRedis,
        db_manager: DatabaseManager,
        async_engine: AsyncEngine,
        sample_trade_event: TradeEvent,
        niche_market: MarketMetadata,
    ) -> None:
        """A brand-new wallet in a niche market is scored, persisted, and alerted."""
        # Arrange
        channel = FakeAlertChannel("discord")
        pipeline = await wire_pipeline(
            make_test_settings(alert_threshold=0.4),
            redis=fake_redis,
            eth=FakeEth(transaction_count=0),
            market=niche_market,
            db_manager=db_manager,
            channels=[channel],
        )

        # Act
        await pipeline.process_trade(sample_trade_event)

        _rows = await persisted_assessments(async_engine)
        # Assert
        assert pipeline.stats.signals_generated == 1

    async def test_on_trade_calls_score_and_alert_when_signals_check_2(
        self,
        fake_redis: FakeAsyncRedis,
        db_manager: DatabaseManager,
        async_engine: AsyncEngine,
        sample_trade_event: TradeEvent,
        niche_market: MarketMetadata,
    ) -> None:
        """A brand-new wallet in a niche market is scored, persisted, and alerted."""
        # Arrange
        channel = FakeAlertChannel("discord")
        pipeline = await wire_pipeline(
            make_test_settings(alert_threshold=0.4),
            redis=fake_redis,
            eth=FakeEth(transaction_count=0),
            market=niche_market,
            db_manager=db_manager,
            channels=[channel],
        )

        # Act
        await pipeline.process_trade(sample_trade_event)

        _rows = await persisted_assessments(async_engine)
        # Assert
        assert pipeline.stats.alerts_sent == 1

    async def test_on_trade_calls_score_and_alert_when_signals_check_3(
        self,
        fake_redis: FakeAsyncRedis,
        db_manager: DatabaseManager,
        async_engine: AsyncEngine,
        sample_trade_event: TradeEvent,
        niche_market: MarketMetadata,
    ) -> None:
        """A brand-new wallet in a niche market is scored, persisted, and alerted."""
        # Arrange
        channel = FakeAlertChannel("discord")
        pipeline = await wire_pipeline(
            make_test_settings(alert_threshold=0.4),
            redis=fake_redis,
            eth=FakeEth(transaction_count=0),
            market=niche_market,
            db_manager=db_manager,
            channels=[channel],
        )

        # Act
        await pipeline.process_trade(sample_trade_event)

        rows = await persisted_assessments(async_engine)
        # Assert
        assert [row.should_alert for row in rows] == [True]

    async def test_on_trade_calls_score_and_alert_when_signals_check_4(
        self,
        fake_redis: FakeAsyncRedis,
        db_manager: DatabaseManager,
        async_engine: AsyncEngine,
        sample_trade_event: TradeEvent,
        niche_market: MarketMetadata,
    ) -> None:
        """A brand-new wallet in a niche market is scored, persisted, and alerted."""
        # Arrange
        channel = FakeAlertChannel("discord")
        pipeline = await wire_pipeline(
            make_test_settings(alert_threshold=0.4),
            redis=fake_redis,
            eth=FakeEth(transaction_count=0),
            market=niche_market,
            db_manager=db_manager,
            channels=[channel],
        )

        # Act
        await pipeline.process_trade(sample_trade_event)

        rows = await persisted_assessments(async_engine)
        # Assert
        assert [(r.signals_triggered, float(r.weighted_score)) for r in rows] == [(1, 0.45)]

    async def test_on_trade_calls_score_and_alert_when_signals_check_5(
        self,
        fake_redis: FakeAsyncRedis,
        db_manager: DatabaseManager,
        async_engine: AsyncEngine,
        sample_trade_event: TradeEvent,
        niche_market: MarketMetadata,
    ) -> None:
        """A brand-new wallet in a niche market is scored, persisted, and alerted."""
        # Arrange
        channel = FakeAlertChannel("discord")
        pipeline = await wire_pipeline(
            make_test_settings(alert_threshold=0.4),
            redis=fake_redis,
            eth=FakeEth(transaction_count=0),
            market=niche_market,
            db_manager=db_manager,
            channels=[channel],
        )

        # Act
        await pipeline.process_trade(sample_trade_event)

        _rows = await persisted_assessments(async_engine)
        # Assert
        assert [alert.links["wallet"] for alert in channel.deliveries] == [
            f"https://polygonscan.com/address/{sample_trade_event.wallet_address}"
        ]


class TestScoreAndAlert:
    """Tests for scoring and alerting with the real scorer, formatter, and dispatcher."""

    async def test_dry_run_skips_dispatch_check_1(
        self,
        fake_redis: FakeAsyncRedis,
        sample_trade_event: TradeEvent,
        niche_market: MarketMetadata,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """Dry run formats the alert and logs it but never hands it to a channel."""
        # Arrange
        channel = FakeAlertChannel("discord")
        pipeline = await wire_pipeline(
            make_test_settings(dry_run=True, persist_assessments=False, alert_threshold=0.4),
            redis=fake_redis,
            eth=FakeEth(transaction_count=0),
            market=niche_market,
            channels=[channel],
        )

        # Act
        with caplog.at_level(logging.INFO):
            await pipeline.process_trade(sample_trade_event)

        # Assert
        assert "[DRY RUN] Would send alert" in caplog.text

    async def test_dry_run_skips_dispatch_check_2(
        self,
        fake_redis: FakeAsyncRedis,
        sample_trade_event: TradeEvent,
        niche_market: MarketMetadata,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """Dry run formats the alert and logs it but never hands it to a channel."""
        # Arrange
        channel = FakeAlertChannel("discord")
        pipeline = await wire_pipeline(
            make_test_settings(dry_run=True, persist_assessments=False, alert_threshold=0.4),
            redis=fake_redis,
            eth=FakeEth(transaction_count=0),
            market=niche_market,
            channels=[channel],
        )

        # Act
        with caplog.at_level(logging.INFO):
            await pipeline.process_trade(sample_trade_event)

        # Assert
        assert channel.deliveries == []

    async def test_dry_run_skips_dispatch_check_3(
        self,
        fake_redis: FakeAsyncRedis,
        sample_trade_event: TradeEvent,
        niche_market: MarketMetadata,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """Dry run formats the alert and logs it but never hands it to a channel."""
        # Arrange
        channel = FakeAlertChannel("discord")
        pipeline = await wire_pipeline(
            make_test_settings(dry_run=True, persist_assessments=False, alert_threshold=0.4),
            redis=fake_redis,
            eth=FakeEth(transaction_count=0),
            market=niche_market,
            channels=[channel],
        )

        # Act
        with caplog.at_level(logging.INFO):
            await pipeline.process_trade(sample_trade_event)

        # Assert
        assert pipeline.stats.alerts_sent == 0

    async def test_no_alert_when_below_threshold_check_1(
        self,
        test_settings: Settings,
        fake_redis: FakeAsyncRedis,
        db_manager: DatabaseManager,
        async_engine: AsyncEngine,
        sample_trade_event: TradeEvent,
    ) -> None:
        """A sub-threshold assessment is persisted and nothing is delivered."""
        # Arrange
        channel = FakeAlertChannel("discord")
        pipeline = await wire_pipeline(
            test_settings,
            redis=fake_redis,
            eth=FakeEth(),
            db_manager=db_manager,
            channels=[channel],
        )
        # Act
        await pipeline.process_trade(sample_trade_event)

        rows = await persisted_assessments(async_engine)
        # Assert
        assert [(row.should_alert, float(row.weighted_score)) for row in rows] == [(False, 0.12)]

    async def test_no_alert_when_below_threshold_check_2(
        self,
        test_settings: Settings,
        fake_redis: FakeAsyncRedis,
        db_manager: DatabaseManager,
        async_engine: AsyncEngine,
        sample_trade_event: TradeEvent,
    ) -> None:
        """A sub-threshold assessment is persisted and nothing is delivered."""
        # Arrange
        channel = FakeAlertChannel("discord")
        pipeline = await wire_pipeline(
            test_settings,
            redis=fake_redis,
            eth=FakeEth(),
            db_manager=db_manager,
            channels=[channel],
        )
        # Act
        await pipeline.process_trade(sample_trade_event)

        _rows = await persisted_assessments(async_engine)
        # Assert
        assert channel.deliveries == []

    async def test_no_alert_when_below_threshold_check_3(
        self,
        test_settings: Settings,
        fake_redis: FakeAsyncRedis,
        db_manager: DatabaseManager,
        async_engine: AsyncEngine,
        sample_trade_event: TradeEvent,
    ) -> None:
        """A sub-threshold assessment is persisted and nothing is delivered."""
        # Arrange
        channel = FakeAlertChannel("discord")
        pipeline = await wire_pipeline(
            test_settings,
            redis=fake_redis,
            eth=FakeEth(),
            db_manager=db_manager,
            channels=[channel],
        )
        # Act
        await pipeline.process_trade(sample_trade_event)

        _rows = await persisted_assessments(async_engine)
        # Assert
        assert pipeline.stats.alerts_sent == 0


class TestPipelineLifecycle:
    """Tests for pipeline lifecycle methods."""

    async def test_cannot_start_when_not_stopped(
        self, fake_redis: FakeAsyncRedis, unused_tcp_port: int
    ) -> None:
        """Should raise error when starting non-stopped pipeline."""
        # Arrange
        pipeline = await wire_pipeline(
            make_test_settings(health_port=unused_tcp_port), redis=fake_redis, eth=FakeEth()
        )
        await pipeline.start()

        # Act and assert
        try:
            with pytest.raises(RuntimeError, match="Cannot start pipeline"):
                await pipeline.start()
        finally:
            await pipeline.stop()

    async def test_stop_when_already_stopped_check_1(self, test_settings: Settings) -> None:
        """Stop should be no-op when already stopped."""
        # Arrange: test_settings is supplied by the fixture.
        # Act
        pipeline = Pipeline(test_settings)
        # Assert
        assert pipeline.state == PipelineState.STOPPED

    async def test_stop_when_already_stopped_check_2(self, test_settings: Settings) -> None:
        """Stop should be no-op when already stopped."""
        # Arrange
        pipeline = Pipeline(test_settings)

        # Act
        await pipeline.stop()
        # Assert
        assert pipeline.state == PipelineState.STOPPED


class TestPipelineContextManager:
    """Tests for async context manager."""

    async def test_context_manager_calls_start_and_stop_check_1(
        self, test_settings: Settings, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Entering the context starts the pipeline and leaving it stops the pipeline."""
        # Arrange
        pipeline = Pipeline(test_settings)
        transitions: list[str] = []

        async def start() -> None:
            transitions.append("start")

        async def stop() -> None:
            transitions.append("stop")

        monkeypatch.setattr(pipeline, "start", start)
        monkeypatch.setattr(pipeline, "stop", stop)

        # Act
        async with pipeline as entered:
            # Assert
            assert entered is pipeline

    async def test_context_manager_calls_start_and_stop_check_2(
        self, test_settings: Settings, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Entering the context starts the pipeline and leaving it stops the pipeline."""
        # Arrange
        pipeline = Pipeline(test_settings)
        transitions: list[str] = []

        async def start() -> None:
            transitions.append("start")

        async def stop() -> None:
            transitions.append("stop")

        monkeypatch.setattr(pipeline, "start", start)
        monkeypatch.setattr(pipeline, "stop", stop)

        # Act
        async with pipeline as _entered:
            # Assert
            assert transitions == ["start"]

    async def test_context_manager_calls_start_and_stop_check_3(
        self, test_settings: Settings, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Entering the context starts the pipeline and leaving it stops the pipeline."""
        # Arrange
        pipeline = Pipeline(test_settings)
        transitions: list[str] = []

        async def start() -> None:
            transitions.append("start")

        async def stop() -> None:
            transitions.append("stop")

        monkeypatch.setattr(pipeline, "start", start)
        monkeypatch.setattr(pipeline, "stop", stop)

        # Act
        async with pipeline as _entered:
            pass

        # Assert
        assert transitions == ["start", "stop"]


class TestIngestionWiring:
    """The poller is a background service that starts before the metadata crawl finishes."""

    async def test_poller_delivers_before_a_blocked_metadata_crawl_completes_check_1(
        self,
        fake_redis: FakeAsyncRedis,
        unused_tcp_port: int,
        sample_trade_event: TradeEvent,
        mainstream_market: MarketMetadata,
    ) -> None:
        # Arrange
        clock = FakeClock(POLL_START)
        server = seeded_server(clock)
        gate = threading.Event()
        log: list[str] = []
        pipeline = await wire_pipeline(
            make_test_settings(health_port=unused_tcp_port),
            redis=fake_redis,
            eth=FakeEth(transaction_count=100),
            market=mainstream_market,
            trades=server,
            poll_clock=clock,
            crawl_gate=gate,
            state_log=log,
        )
        # Assert: installation exposes the metadata worker.
        assert pipeline.metadata_sync is not None

        # Act
        try:
            await asyncio.wait_for(pipeline.start(), timeout=2.0)
            await publish_after_first_poll(server, v2_row(pipeline_row(sample_trade_event, clock)))
            await run_until(lambda: pipeline.stats.trades_processed >= 1)

        finally:
            gate.set()
            await asyncio.wait_for(pipeline.stop(), timeout=2.0)

        _poller_stopped = log.index("poller:stopped")
        _metadata_stopping = log.index("metadata:stopping")

    async def test_poller_delivers_before_a_blocked_metadata_crawl_completes_check_2(
        self,
        fake_redis: FakeAsyncRedis,
        unused_tcp_port: int,
        sample_trade_event: TradeEvent,
        mainstream_market: MarketMetadata,
    ) -> None:
        # Arrange
        clock = FakeClock(POLL_START)
        server = seeded_server(clock)
        gate = threading.Event()
        log: list[str] = []
        pipeline = await wire_pipeline(
            make_test_settings(health_port=unused_tcp_port),
            redis=fake_redis,
            eth=FakeEth(transaction_count=100),
            market=mainstream_market,
            trades=server,
            poll_clock=clock,
            crawl_gate=gate,
            state_log=log,
        )

        # Act
        try:
            await asyncio.wait_for(pipeline.start(), timeout=2.0)
            await publish_after_first_poll(server, v2_row(pipeline_row(sample_trade_event, clock)))
            await run_until(lambda: pipeline.stats.trades_processed >= 1)

            # Assert
            assert _required(pipeline.metadata_sync).state in {
                SyncState.STARTING,
                SyncState.SYNCING,
            }
        finally:
            gate.set()
            await asyncio.wait_for(pipeline.stop(), timeout=2.0)

        _poller_stopped = log.index("poller:stopped")
        _metadata_stopping = log.index("metadata:stopping")

    async def test_poller_delivers_before_a_blocked_metadata_crawl_completes_check_3(
        self,
        fake_redis: FakeAsyncRedis,
        unused_tcp_port: int,
        sample_trade_event: TradeEvent,
        mainstream_market: MarketMetadata,
    ) -> None:
        # Arrange
        clock = FakeClock(POLL_START)
        server = seeded_server(clock)
        gate = threading.Event()
        log: list[str] = []
        pipeline = await wire_pipeline(
            make_test_settings(health_port=unused_tcp_port),
            redis=fake_redis,
            eth=FakeEth(transaction_count=100),
            market=mainstream_market,
            trades=server,
            poll_clock=clock,
            crawl_gate=gate,
            state_log=log,
        )

        # Act
        try:
            await asyncio.wait_for(pipeline.start(), timeout=2.0)
            await publish_after_first_poll(server, v2_row(pipeline_row(sample_trade_event, clock)))
            await run_until(lambda: pipeline.stats.trades_processed >= 1)

            # Assert
            assert pipeline.stats.trades_processed == 1
        finally:
            gate.set()
            await asyncio.wait_for(pipeline.stop(), timeout=2.0)

        _poller_stopped = log.index("poller:stopped")
        _metadata_stopping = log.index("metadata:stopping")

    async def test_poller_delivers_before_a_blocked_metadata_crawl_completes_check_4(
        self,
        fake_redis: FakeAsyncRedis,
        unused_tcp_port: int,
        sample_trade_event: TradeEvent,
        mainstream_market: MarketMetadata,
    ) -> None:
        # Arrange
        clock = FakeClock(POLL_START)
        server = seeded_server(clock)
        gate = threading.Event()
        log: list[str] = []
        pipeline = await wire_pipeline(
            make_test_settings(health_port=unused_tcp_port),
            redis=fake_redis,
            eth=FakeEth(transaction_count=100),
            market=mainstream_market,
            trades=server,
            poll_clock=clock,
            crawl_gate=gate,
            state_log=log,
        )

        # Act
        try:
            await asyncio.wait_for(pipeline.start(), timeout=2.0)
            await publish_after_first_poll(server, v2_row(pipeline_row(sample_trade_event, clock)))
            await run_until(lambda: pipeline.stats.trades_processed >= 1)

            # Assert
            assert pipeline.stats.errors == 0
        finally:
            gate.set()
            await asyncio.wait_for(pipeline.stop(), timeout=2.0)

        _poller_stopped = log.index("poller:stopped")
        _metadata_stopping = log.index("metadata:stopping")

    async def test_poller_delivers_before_a_blocked_metadata_crawl_completes_check_5(
        self,
        fake_redis: FakeAsyncRedis,
        unused_tcp_port: int,
        sample_trade_event: TradeEvent,
        mainstream_market: MarketMetadata,
    ) -> None:
        # Arrange
        clock = FakeClock(POLL_START)
        server = seeded_server(clock)
        gate = threading.Event()
        log: list[str] = []
        pipeline = await wire_pipeline(
            make_test_settings(health_port=unused_tcp_port),
            redis=fake_redis,
            eth=FakeEth(transaction_count=100),
            market=mainstream_market,
            trades=server,
            poll_clock=clock,
            crawl_gate=gate,
            state_log=log,
        )

        # Act
        try:
            await asyncio.wait_for(pipeline.start(), timeout=2.0)
            await publish_after_first_poll(server, v2_row(pipeline_row(sample_trade_event, clock)))
            await run_until(lambda: pipeline.stats.trades_processed >= 1)

            # Assert
            assert "poller:running" in log
        finally:
            gate.set()
            await asyncio.wait_for(pipeline.stop(), timeout=2.0)

        _poller_stopped = log.index("poller:stopped")
        _metadata_stopping = log.index("metadata:stopping")

    async def test_poller_delivers_before_a_blocked_metadata_crawl_completes_check_6(
        self,
        fake_redis: FakeAsyncRedis,
        unused_tcp_port: int,
        sample_trade_event: TradeEvent,
        mainstream_market: MarketMetadata,
    ) -> None:
        # Arrange
        clock = FakeClock(POLL_START)
        server = seeded_server(clock)
        gate = threading.Event()
        log: list[str] = []
        pipeline = await wire_pipeline(
            make_test_settings(health_port=unused_tcp_port),
            redis=fake_redis,
            eth=FakeEth(transaction_count=100),
            market=mainstream_market,
            trades=server,
            poll_clock=clock,
            crawl_gate=gate,
            state_log=log,
        )

        # Act
        try:
            await asyncio.wait_for(pipeline.start(), timeout=2.0)
            await publish_after_first_poll(server, v2_row(pipeline_row(sample_trade_event, clock)))
            await run_until(lambda: pipeline.stats.trades_processed >= 1)

            # Assert
            assert "metadata:idle" not in log
        finally:
            gate.set()
            await asyncio.wait_for(pipeline.stop(), timeout=2.0)

        _poller_stopped = log.index("poller:stopped")
        _metadata_stopping = log.index("metadata:stopping")

    async def test_poller_delivers_before_a_blocked_metadata_crawl_completes_check_7(
        self,
        fake_redis: FakeAsyncRedis,
        unused_tcp_port: int,
        sample_trade_event: TradeEvent,
        mainstream_market: MarketMetadata,
    ) -> None:
        # Arrange
        clock = FakeClock(POLL_START)
        server = seeded_server(clock)
        gate = threading.Event()
        log: list[str] = []
        pipeline = await wire_pipeline(
            make_test_settings(health_port=unused_tcp_port),
            redis=fake_redis,
            eth=FakeEth(transaction_count=100),
            market=mainstream_market,
            trades=server,
            poll_clock=clock,
            crawl_gate=gate,
            state_log=log,
        )

        # Act
        try:
            await asyncio.wait_for(pipeline.start(), timeout=2.0)
            await publish_after_first_poll(server, v2_row(pipeline_row(sample_trade_event, clock)))
            await run_until(lambda: pipeline.stats.trades_processed >= 1)

        finally:
            gate.set()
            await asyncio.wait_for(pipeline.stop(), timeout=2.0)

        poller_stopped = log.index("poller:stopped")
        metadata_stopping = log.index("metadata:stopping")
        # Assert
        assert poller_stopped < metadata_stopping

    async def test_poller_delivers_before_a_blocked_metadata_crawl_completes_check_8(
        self,
        fake_redis: FakeAsyncRedis,
        unused_tcp_port: int,
        sample_trade_event: TradeEvent,
        mainstream_market: MarketMetadata,
    ) -> None:
        # Arrange
        clock = FakeClock(POLL_START)
        server = seeded_server(clock)
        gate = threading.Event()
        log: list[str] = []
        pipeline = await wire_pipeline(
            make_test_settings(health_port=unused_tcp_port),
            redis=fake_redis,
            eth=FakeEth(transaction_count=100),
            market=mainstream_market,
            trades=server,
            poll_clock=clock,
            crawl_gate=gate,
            state_log=log,
        )

        # Act
        try:
            await asyncio.wait_for(pipeline.start(), timeout=2.0)
            await publish_after_first_poll(server, v2_row(pipeline_row(sample_trade_event, clock)))
            await run_until(lambda: pipeline.stats.trades_processed >= 1)

        finally:
            gate.set()
            await asyncio.wait_for(pipeline.stop(), timeout=2.0)

        _poller_stopped = log.index("poller:stopped")
        _metadata_stopping = log.index("metadata:stopping")
        # Assert
        assert pipeline.poller is not None

    async def test_poller_delivers_before_a_blocked_metadata_crawl_completes_check_9(
        self,
        fake_redis: FakeAsyncRedis,
        unused_tcp_port: int,
        sample_trade_event: TradeEvent,
        mainstream_market: MarketMetadata,
    ) -> None:
        # Arrange
        clock = FakeClock(POLL_START)
        server = seeded_server(clock)
        gate = threading.Event()
        log: list[str] = []
        pipeline = await wire_pipeline(
            make_test_settings(health_port=unused_tcp_port),
            redis=fake_redis,
            eth=FakeEth(transaction_count=100),
            market=mainstream_market,
            trades=server,
            poll_clock=clock,
            crawl_gate=gate,
            state_log=log,
        )

        # Act
        try:
            await asyncio.wait_for(pipeline.start(), timeout=2.0)
            await publish_after_first_poll(server, v2_row(pipeline_row(sample_trade_event, clock)))
            await run_until(lambda: pipeline.stats.trades_processed >= 1)

        finally:
            gate.set()
            await asyncio.wait_for(pipeline.stop(), timeout=2.0)

        _poller_stopped = log.index("poller:stopped")
        _metadata_stopping = log.index("metadata:stopping")
        # Assert
        assert _required(pipeline.poller).state is IngestionState.STOPPED

    async def test_polled_observations_reach_detection_scoring_persistence_and_delivery_check_1(
        self,
        fake_redis: FakeAsyncRedis,
        db_manager: DatabaseManager,
        async_engine: AsyncEngine,
        sample_trade_event: TradeEvent,
        niche_market: MarketMetadata,
    ) -> None:
        # Arrange
        clock = FakeClock(POLL_START)
        server = seeded_server(clock)
        channel = FakeAlertChannel("discord")
        pipeline = await wire_journey_pipeline(
            make_test_settings(alert_threshold=0.4),
            redis=fake_redis,
            market=niche_market,
            db_manager=db_manager,
            channels=[channel],
            trades=server,
            poll_clock=clock,
        )

        # Act
        async with running_pipeline(pipeline):
            await publish_after_first_poll(server, v2_row(pipeline_row(sample_trade_event, clock)))
            await run_until(lambda: len(channel.deliveries) >= 1)
            await run_until(lambda: len(server.requests) >= 4)

        rows = await persisted_assessments(async_engine)
        # Assert
        assert [row.should_alert for row in rows] == [True]

    async def test_polled_observations_reach_detection_scoring_persistence_and_delivery_check_2(
        self,
        fake_redis: FakeAsyncRedis,
        db_manager: DatabaseManager,
        async_engine: AsyncEngine,
        sample_trade_event: TradeEvent,
        niche_market: MarketMetadata,
    ) -> None:
        # Arrange
        clock = FakeClock(POLL_START)
        server = seeded_server(clock)
        channel = FakeAlertChannel("discord")
        pipeline = await wire_journey_pipeline(
            make_test_settings(alert_threshold=0.4),
            redis=fake_redis,
            market=niche_market,
            db_manager=db_manager,
            channels=[channel],
            trades=server,
            poll_clock=clock,
        )

        # Act
        async with running_pipeline(pipeline):
            await publish_after_first_poll(server, v2_row(pipeline_row(sample_trade_event, clock)))
            await run_until(lambda: len(channel.deliveries) >= 1)
            await run_until(lambda: len(server.requests) >= 4)

        rows = await persisted_assessments(async_engine)
        # Assert
        assert rows[0].wallet_address == sample_trade_event.wallet_address.lower()

    async def test_polled_observations_reach_detection_scoring_persistence_and_delivery_check_3(
        self,
        fake_redis: FakeAsyncRedis,
        db_manager: DatabaseManager,
        async_engine: AsyncEngine,
        sample_trade_event: TradeEvent,
        niche_market: MarketMetadata,
    ) -> None:
        # Arrange
        clock = FakeClock(POLL_START)
        server = seeded_server(clock)
        channel = FakeAlertChannel("discord")
        pipeline = await wire_journey_pipeline(
            make_test_settings(alert_threshold=0.4),
            redis=fake_redis,
            market=niche_market,
            db_manager=db_manager,
            channels=[channel],
            trades=server,
            poll_clock=clock,
        )

        # Act
        async with running_pipeline(pipeline):
            await publish_after_first_poll(server, v2_row(pipeline_row(sample_trade_event, clock)))
            await run_until(lambda: len(channel.deliveries) >= 1)
            await run_until(lambda: len(server.requests) >= 4)

        rows = await persisted_assessments(async_engine)
        # Assert
        assert rows[0].trade_id == trade_row(timestamp=0, transaction=9)["transactionHash"]

    async def test_polled_observations_reach_detection_scoring_persistence_and_delivery_check_4(
        self,
        fake_redis: FakeAsyncRedis,
        db_manager: DatabaseManager,
        async_engine: AsyncEngine,
        sample_trade_event: TradeEvent,
        niche_market: MarketMetadata,
    ) -> None:
        # Arrange
        clock = FakeClock(POLL_START)
        server = seeded_server(clock)
        channel = FakeAlertChannel("discord")
        pipeline = await wire_journey_pipeline(
            make_test_settings(alert_threshold=0.4),
            redis=fake_redis,
            market=niche_market,
            db_manager=db_manager,
            channels=[channel],
            trades=server,
            poll_clock=clock,
        )

        # Act
        async with running_pipeline(pipeline):
            await publish_after_first_poll(server, v2_row(pipeline_row(sample_trade_event, clock)))
            await run_until(lambda: len(channel.deliveries) >= 1)
            await run_until(lambda: len(server.requests) >= 4)

        _rows = await persisted_assessments(async_engine)
        # Assert
        assert [alert.links["wallet"] for alert in channel.deliveries] == [
            f"https://polygonscan.com/address/{sample_trade_event.wallet_address}"
        ]

    async def test_polled_observations_reach_detection_scoring_persistence_and_delivery_check_5(
        self,
        fake_redis: FakeAsyncRedis,
        db_manager: DatabaseManager,
        async_engine: AsyncEngine,
        sample_trade_event: TradeEvent,
        niche_market: MarketMetadata,
    ) -> None:
        # Arrange
        clock = FakeClock(POLL_START)
        server = seeded_server(clock)
        channel = FakeAlertChannel("discord")
        pipeline = await wire_journey_pipeline(
            make_test_settings(alert_threshold=0.4),
            redis=fake_redis,
            market=niche_market,
            db_manager=db_manager,
            channels=[channel],
            trades=server,
            poll_clock=clock,
        )

        # Act
        async with running_pipeline(pipeline):
            await publish_after_first_poll(server, v2_row(pipeline_row(sample_trade_event, clock)))
            await run_until(lambda: len(channel.deliveries) >= 1)
            await run_until(lambda: len(server.requests) >= 4)

        _rows = await persisted_assessments(async_engine)
        # Assert
        assert pipeline.stats.trades_processed == 1

    async def test_polled_observations_reach_detection_scoring_persistence_and_delivery_check_6(
        self,
        fake_redis: FakeAsyncRedis,
        db_manager: DatabaseManager,
        async_engine: AsyncEngine,
        sample_trade_event: TradeEvent,
        niche_market: MarketMetadata,
    ) -> None:
        # Arrange
        clock = FakeClock(POLL_START)
        server = seeded_server(clock)
        channel = FakeAlertChannel("discord")
        pipeline = await wire_journey_pipeline(
            make_test_settings(alert_threshold=0.4),
            redis=fake_redis,
            market=niche_market,
            db_manager=db_manager,
            channels=[channel],
            trades=server,
            poll_clock=clock,
        )

        # Act
        async with running_pipeline(pipeline):
            await publish_after_first_poll(server, v2_row(pipeline_row(sample_trade_event, clock)))
            await run_until(lambda: len(channel.deliveries) >= 1)
            await run_until(lambda: len(server.requests) >= 4)

        _rows = await persisted_assessments(async_engine)
        # Assert
        assert pipeline.stats.alerts_sent == 1

    async def test_terminal_ingestion_failure_is_recorded_on_pipeline_stats_check_1(
        self,
        test_settings: Settings,
        fake_redis: FakeAsyncRedis,
    ) -> None:
        # Arrange
        clock = FakeClock(POLL_START)
        server = FakeV2TradesServer(clock=clock)
        pipeline = await wire_pipeline(
            test_settings, redis=fake_redis, eth=FakeEth(), trades=server, poll_clock=clock
        )
        # Assert: installation exposes the poller.
        assert pipeline.poller is not None
        from tests.fakes import terminal

        server.fail_next(terminal(401))

        # Act
        await _required(pipeline.poller).run_cycle()

    async def test_terminal_ingestion_failure_is_recorded_on_pipeline_stats_check_2(
        self,
        test_settings: Settings,
        fake_redis: FakeAsyncRedis,
    ) -> None:
        # Arrange
        clock = FakeClock(POLL_START)
        server = FakeV2TradesServer(clock=clock)
        pipeline = await wire_pipeline(
            test_settings, redis=fake_redis, eth=FakeEth(), trades=server, poll_clock=clock
        )
        from tests.fakes import terminal

        server.fail_next(terminal(401))

        # Act
        await _required(pipeline.poller).run_cycle()

        # Assert
        assert _required(pipeline.poller).state is IngestionState.FAILED

    async def test_terminal_ingestion_failure_is_recorded_on_pipeline_stats_check_3(
        self,
        test_settings: Settings,
        fake_redis: FakeAsyncRedis,
    ) -> None:
        # Arrange
        clock = FakeClock(POLL_START)
        server = FakeV2TradesServer(clock=clock)
        pipeline = await wire_pipeline(
            test_settings, redis=fake_redis, eth=FakeEth(), trades=server, poll_clock=clock
        )
        from tests.fakes import terminal

        server.fail_next(terminal(401))

        # Act
        await _required(pipeline.poller).run_cycle()

        # Assert
        assert pipeline.stats.errors == 1

    async def test_terminal_ingestion_failure_is_recorded_on_pipeline_stats_check_4(
        self,
        test_settings: Settings,
        fake_redis: FakeAsyncRedis,
    ) -> None:
        # Arrange
        clock = FakeClock(POLL_START)
        server = FakeV2TradesServer(clock=clock)
        pipeline = await wire_pipeline(
            test_settings, redis=fake_redis, eth=FakeEth(), trades=server, poll_clock=clock
        )
        from tests.fakes import terminal

        server.fail_next(terminal(401))

        # Act
        await _required(pipeline.poller).run_cycle()

        # Assert
        assert pipeline.stats.last_error is not None

    async def test_terminal_ingestion_failure_is_recorded_on_pipeline_stats_check_5(
        self,
        test_settings: Settings,
        fake_redis: FakeAsyncRedis,
    ) -> None:
        # Arrange
        clock = FakeClock(POLL_START)
        server = FakeV2TradesServer(clock=clock)
        pipeline = await wire_pipeline(
            test_settings, redis=fake_redis, eth=FakeEth(), trades=server, poll_clock=clock
        )
        from tests.fakes import terminal

        server.fail_next(terminal(401))

        # Act
        await _required(pipeline.poller).run_cycle()

        # Assert
        assert "401" in _required(pipeline.stats.last_error)

    async def test_terminal_ingestion_failure_is_recorded_on_pipeline_stats_check_6(
        self,
        test_settings: Settings,
        fake_redis: FakeAsyncRedis,
    ) -> None:
        # Arrange
        clock = FakeClock(POLL_START)
        server = FakeV2TradesServer(clock=clock)
        pipeline = await wire_pipeline(
            test_settings, redis=fake_redis, eth=FakeEth(), trades=server, poll_clock=clock
        )
        from tests.fakes import terminal

        server.fail_next(terminal(401))

        # Act
        await _required(pipeline.poller).run_cycle()

        # Assert
        assert pipeline.state is PipelineState.STOPPED


class TestIngestionRestart:
    """Slice 001's contribution to the end-to-end harness: a restart inside the horizon."""

    async def test_restart_delivers_every_missed_trade_once_and_replays_nothing_check_1(
        self,
        fake_redis: FakeAsyncRedis,
        unused_tcp_port: int,
        db_manager: DatabaseManager,
        async_engine: AsyncEngine,
        sample_trade_event: TradeEvent,
        niche_market: MarketMetadata,
    ) -> None:
        # Arrange
        clock = FakeClock(POLL_START)
        server = seeded_server(clock)
        first_channel = FakeAlertChannel("discord")
        first = await wire_pipeline(
            make_test_settings(alert_threshold=0.4, health_port=unused_tcp_port),
            redis=fake_redis,
            eth=FakeEth(transaction_count=0),
            market=niche_market,
            db_manager=db_manager,
            channels=[first_channel],
            trades=server,
            poll_clock=clock,
        )
        # Act: process and stop the first instance.
        try:
            await asyncio.wait_for(first.start(), timeout=2.0)
            await publish_after_first_poll(server, v2_row(pipeline_row(sample_trade_event, clock)))
            await run_until(lambda: len(first_channel.deliveries) >= 1)
        finally:
            await asyncio.wait_for(first.stop(), timeout=2.0)
        # Assert
        assert first.poller is not None
        _boundary_at_stop = _required(first.poller).status.boundary_time

        # Arrange the missed observations and second instance.
        clock.advance(120)
        missed = [
            dict(pipeline_row(sample_trade_event, clock), timestamp=int(clock.now) - 30 + n)
            for n in range(3)
        ]
        for index, row in enumerate(missed):
            row["transactionHash"] = "0x" + f"{100 + index:064x}"
        server.publish(v2_row(missed[2]))
        server.publish(v2_row(missed[0]))
        server.publish(v2_row(missed[1]))
        second_channel = FakeAlertChannel("discord")
        second = await wire_pipeline(
            make_test_settings(alert_threshold=0.4, health_port=unused_tcp_port),
            redis=fake_redis,
            eth=FakeEth(transaction_count=0),
            market=niche_market,
            db_manager=db_manager,
            channels=[second_channel],
            trades=server,
            poll_clock=clock,
        )
        # Act: resume polling.
        try:
            await asyncio.wait_for(second.start(), timeout=2.0)
            await run_until(lambda: second.stats.trades_processed >= 3)
            await run_until(lambda: len(server.requests) >= 8)
        finally:
            await asyncio.wait_for(second.stop(), timeout=2.0)

        _status = _required(second.poller).status
        _rows = await persisted_assessments(async_engine)

    async def test_restart_delivers_every_missed_trade_once_and_replays_nothing_check_2(
        self,
        fake_redis: FakeAsyncRedis,
        unused_tcp_port: int,
        db_manager: DatabaseManager,
        async_engine: AsyncEngine,
        sample_trade_event: TradeEvent,
        niche_market: MarketMetadata,
    ) -> None:
        # Arrange
        clock = FakeClock(POLL_START)
        server = seeded_server(clock)
        first_channel = FakeAlertChannel("discord")
        first = await wire_pipeline(
            make_test_settings(alert_threshold=0.4, health_port=unused_tcp_port),
            redis=fake_redis,
            eth=FakeEth(transaction_count=0),
            market=niche_market,
            db_manager=db_manager,
            channels=[first_channel],
            trades=server,
            poll_clock=clock,
        )
        # Act: process and stop the first instance.
        try:
            await asyncio.wait_for(first.start(), timeout=2.0)
            await publish_after_first_poll(server, v2_row(pipeline_row(sample_trade_event, clock)))
            await run_until(lambda: len(first_channel.deliveries) >= 1)
        finally:
            await asyncio.wait_for(first.stop(), timeout=2.0)
        _boundary_at_stop = _required(first.poller).status.boundary_time

        # Arrange the missed observations and second instance.
        clock.advance(120)
        missed = [
            dict(pipeline_row(sample_trade_event, clock), timestamp=int(clock.now) - 30 + n)
            for n in range(3)
        ]
        for index, row in enumerate(missed):
            row["transactionHash"] = "0x" + f"{100 + index:064x}"
        server.publish(v2_row(missed[2]))
        server.publish(v2_row(missed[0]))
        server.publish(v2_row(missed[1]))
        second_channel = FakeAlertChannel("discord")
        second = await wire_pipeline(
            make_test_settings(alert_threshold=0.4, health_port=unused_tcp_port),
            redis=fake_redis,
            eth=FakeEth(transaction_count=0),
            market=niche_market,
            db_manager=db_manager,
            channels=[second_channel],
            trades=server,
            poll_clock=clock,
        )
        # Act: resume polling.
        try:
            await asyncio.wait_for(second.start(), timeout=2.0)
            await run_until(lambda: second.stats.trades_processed >= 3)
            await run_until(lambda: len(server.requests) >= 8)
        finally:
            await asyncio.wait_for(second.stop(), timeout=2.0)

        # Assert
        assert second.poller is not None
        _status = _required(second.poller).status
        _rows = await persisted_assessments(async_engine)

    async def test_restart_delivers_every_missed_trade_once_and_replays_nothing_check_3(
        self,
        fake_redis: FakeAsyncRedis,
        unused_tcp_port: int,
        db_manager: DatabaseManager,
        async_engine: AsyncEngine,
        sample_trade_event: TradeEvent,
        niche_market: MarketMetadata,
    ) -> None:
        # Arrange
        clock = FakeClock(POLL_START)
        server = seeded_server(clock)
        first_channel = FakeAlertChannel("discord")
        first = await wire_pipeline(
            make_test_settings(alert_threshold=0.4, health_port=unused_tcp_port),
            redis=fake_redis,
            eth=FakeEth(transaction_count=0),
            market=niche_market,
            db_manager=db_manager,
            channels=[first_channel],
            trades=server,
            poll_clock=clock,
        )
        # Act: process and stop the first instance.
        try:
            await asyncio.wait_for(first.start(), timeout=2.0)
            await publish_after_first_poll(server, v2_row(pipeline_row(sample_trade_event, clock)))
            await run_until(lambda: len(first_channel.deliveries) >= 1)
        finally:
            await asyncio.wait_for(first.stop(), timeout=2.0)
        boundary_at_stop = _required(first.poller).status.boundary_time

        # Arrange the missed observations and second instance.
        clock.advance(120)
        missed = [
            dict(pipeline_row(sample_trade_event, clock), timestamp=int(clock.now) - 30 + n)
            for n in range(3)
        ]
        for index, row in enumerate(missed):
            row["transactionHash"] = "0x" + f"{100 + index:064x}"
        server.publish(v2_row(missed[2]))
        server.publish(v2_row(missed[0]))
        server.publish(v2_row(missed[1]))
        second_channel = FakeAlertChannel("discord")
        second = await wire_pipeline(
            make_test_settings(alert_threshold=0.4, health_port=unused_tcp_port),
            redis=fake_redis,
            eth=FakeEth(transaction_count=0),
            market=niche_market,
            db_manager=db_manager,
            channels=[second_channel],
            trades=server,
            poll_clock=clock,
        )
        # Act: resume polling.
        try:
            await asyncio.wait_for(second.start(), timeout=2.0)
            await run_until(lambda: second.stats.trades_processed >= 3)
            await run_until(lambda: len(server.requests) >= 8)
        finally:
            await asyncio.wait_for(second.stop(), timeout=2.0)

        _status = _required(second.poller).status
        # Assert
        assert boundary_at_stop is not None
        _rows = await persisted_assessments(async_engine)

    async def test_restart_delivers_every_missed_trade_once_and_replays_nothing_check_4(
        self,
        fake_redis: FakeAsyncRedis,
        unused_tcp_port: int,
        db_manager: DatabaseManager,
        async_engine: AsyncEngine,
        sample_trade_event: TradeEvent,
        niche_market: MarketMetadata,
    ) -> None:
        # Arrange
        clock = FakeClock(POLL_START)
        server = seeded_server(clock)
        first_channel = FakeAlertChannel("discord")
        first = await wire_pipeline(
            make_test_settings(alert_threshold=0.4, health_port=unused_tcp_port),
            redis=fake_redis,
            eth=FakeEth(transaction_count=0),
            market=niche_market,
            db_manager=db_manager,
            channels=[first_channel],
            trades=server,
            poll_clock=clock,
        )
        # Act: process and stop the first instance.
        try:
            await asyncio.wait_for(first.start(), timeout=2.0)
            await publish_after_first_poll(server, v2_row(pipeline_row(sample_trade_event, clock)))
            await run_until(lambda: len(first_channel.deliveries) >= 1)
        finally:
            await asyncio.wait_for(first.stop(), timeout=2.0)
        boundary_at_stop = _required(first.poller).status.boundary_time

        # Arrange the missed observations and second instance.
        clock.advance(120)
        missed = [
            dict(pipeline_row(sample_trade_event, clock), timestamp=int(clock.now) - 30 + n)
            for n in range(3)
        ]
        for index, row in enumerate(missed):
            row["transactionHash"] = "0x" + f"{100 + index:064x}"
        server.publish(v2_row(missed[2]))
        server.publish(v2_row(missed[0]))
        server.publish(v2_row(missed[1]))
        second_channel = FakeAlertChannel("discord")
        second = await wire_pipeline(
            make_test_settings(alert_threshold=0.4, health_port=unused_tcp_port),
            redis=fake_redis,
            eth=FakeEth(transaction_count=0),
            market=niche_market,
            db_manager=db_manager,
            channels=[second_channel],
            trades=server,
            poll_clock=clock,
        )
        # Act: resume polling.
        try:
            await asyncio.wait_for(second.start(), timeout=2.0)
            await run_until(lambda: second.stats.trades_processed >= 3)
            await run_until(lambda: len(server.requests) >= 8)
        finally:
            await asyncio.wait_for(second.stop(), timeout=2.0)

        status = _required(second.poller).status
        # Assert
        assert status.boundary_time is not None and status.boundary_time > _required(
            boundary_at_stop
        )
        _rows = await persisted_assessments(async_engine)

    async def test_restart_delivers_every_missed_trade_once_and_replays_nothing_check_5(
        self,
        fake_redis: FakeAsyncRedis,
        unused_tcp_port: int,
        db_manager: DatabaseManager,
        async_engine: AsyncEngine,
        sample_trade_event: TradeEvent,
        niche_market: MarketMetadata,
    ) -> None:
        # Arrange
        clock = FakeClock(POLL_START)
        server = seeded_server(clock)
        first_channel = FakeAlertChannel("discord")
        first = await wire_pipeline(
            make_test_settings(alert_threshold=0.4, health_port=unused_tcp_port),
            redis=fake_redis,
            eth=FakeEth(transaction_count=0),
            market=niche_market,
            db_manager=db_manager,
            channels=[first_channel],
            trades=server,
            poll_clock=clock,
        )
        # Act: process and stop the first instance.
        try:
            await asyncio.wait_for(first.start(), timeout=2.0)
            await publish_after_first_poll(server, v2_row(pipeline_row(sample_trade_event, clock)))
            await run_until(lambda: len(first_channel.deliveries) >= 1)
        finally:
            await asyncio.wait_for(first.stop(), timeout=2.0)
        _boundary_at_stop = _required(first.poller).status.boundary_time

        # Arrange the missed observations and second instance.
        clock.advance(120)
        missed = [
            dict(pipeline_row(sample_trade_event, clock), timestamp=int(clock.now) - 30 + n)
            for n in range(3)
        ]
        for index, row in enumerate(missed):
            row["transactionHash"] = "0x" + f"{100 + index:064x}"
        server.publish(v2_row(missed[2]))
        server.publish(v2_row(missed[0]))
        server.publish(v2_row(missed[1]))
        second_channel = FakeAlertChannel("discord")
        second = await wire_pipeline(
            make_test_settings(alert_threshold=0.4, health_port=unused_tcp_port),
            redis=fake_redis,
            eth=FakeEth(transaction_count=0),
            market=niche_market,
            db_manager=db_manager,
            channels=[second_channel],
            trades=server,
            poll_clock=clock,
        )
        # Act: resume polling.
        try:
            await asyncio.wait_for(second.start(), timeout=2.0)
            await run_until(lambda: second.stats.trades_processed >= 3)
            await run_until(lambda: len(server.requests) >= 8)
        finally:
            await asyncio.wait_for(second.stop(), timeout=2.0)

        status = _required(second.poller).status
        # Assert
        assert status.loss_events == ()
        _rows = await persisted_assessments(async_engine)

    async def test_restart_delivers_every_missed_trade_once_and_replays_nothing_check_6(
        self,
        fake_redis: FakeAsyncRedis,
        unused_tcp_port: int,
        db_manager: DatabaseManager,
        async_engine: AsyncEngine,
        sample_trade_event: TradeEvent,
        niche_market: MarketMetadata,
    ) -> None:
        # Arrange
        clock = FakeClock(POLL_START)
        server = seeded_server(clock)
        first_channel = FakeAlertChannel("discord")
        first = await wire_pipeline(
            make_test_settings(alert_threshold=0.4, health_port=unused_tcp_port),
            redis=fake_redis,
            eth=FakeEth(transaction_count=0),
            market=niche_market,
            db_manager=db_manager,
            channels=[first_channel],
            trades=server,
            poll_clock=clock,
        )
        # Act: process and stop the first instance.
        try:
            await asyncio.wait_for(first.start(), timeout=2.0)
            await publish_after_first_poll(server, v2_row(pipeline_row(sample_trade_event, clock)))
            await run_until(lambda: len(first_channel.deliveries) >= 1)
        finally:
            await asyncio.wait_for(first.stop(), timeout=2.0)
        _boundary_at_stop = _required(first.poller).status.boundary_time

        # Arrange the missed observations and second instance.
        clock.advance(120)
        missed = [
            dict(pipeline_row(sample_trade_event, clock), timestamp=int(clock.now) - 30 + n)
            for n in range(3)
        ]
        for index, row in enumerate(missed):
            row["transactionHash"] = "0x" + f"{100 + index:064x}"
        server.publish(v2_row(missed[2]))
        server.publish(v2_row(missed[0]))
        server.publish(v2_row(missed[1]))
        second_channel = FakeAlertChannel("discord")
        second = await wire_pipeline(
            make_test_settings(alert_threshold=0.4, health_port=unused_tcp_port),
            redis=fake_redis,
            eth=FakeEth(transaction_count=0),
            market=niche_market,
            db_manager=db_manager,
            channels=[second_channel],
            trades=server,
            poll_clock=clock,
        )
        # Act: resume polling.
        try:
            await asyncio.wait_for(second.start(), timeout=2.0)
            await run_until(lambda: second.stats.trades_processed >= 3)
            await run_until(lambda: len(server.requests) >= 8)
        finally:
            await asyncio.wait_for(second.stop(), timeout=2.0)

        _status = _required(second.poller).status
        # Assert
        assert second.stats.trades_processed == 3
        _rows = await persisted_assessments(async_engine)

    async def test_restart_delivers_every_missed_trade_once_and_replays_nothing_check_7(
        self,
        fake_redis: FakeAsyncRedis,
        unused_tcp_port: int,
        db_manager: DatabaseManager,
        async_engine: AsyncEngine,
        sample_trade_event: TradeEvent,
        niche_market: MarketMetadata,
    ) -> None:
        # Arrange
        clock = FakeClock(POLL_START)
        server = seeded_server(clock)
        first_channel = FakeAlertChannel("discord")
        first = await wire_pipeline(
            make_test_settings(alert_threshold=0.4, health_port=unused_tcp_port),
            redis=fake_redis,
            eth=FakeEth(transaction_count=0),
            market=niche_market,
            db_manager=db_manager,
            channels=[first_channel],
            trades=server,
            poll_clock=clock,
        )
        # Act: process and stop the first instance.
        try:
            await asyncio.wait_for(first.start(), timeout=2.0)
            await publish_after_first_poll(server, v2_row(pipeline_row(sample_trade_event, clock)))
            await run_until(lambda: len(first_channel.deliveries) >= 1)
        finally:
            await asyncio.wait_for(first.stop(), timeout=2.0)
        _boundary_at_stop = _required(first.poller).status.boundary_time

        # Arrange the missed observations and second instance.
        clock.advance(120)
        missed = [
            dict(pipeline_row(sample_trade_event, clock), timestamp=int(clock.now) - 30 + n)
            for n in range(3)
        ]
        for index, row in enumerate(missed):
            row["transactionHash"] = "0x" + f"{100 + index:064x}"
        server.publish(v2_row(missed[2]))
        server.publish(v2_row(missed[0]))
        server.publish(v2_row(missed[1]))
        second_channel = FakeAlertChannel("discord")
        second = await wire_pipeline(
            make_test_settings(alert_threshold=0.4, health_port=unused_tcp_port),
            redis=fake_redis,
            eth=FakeEth(transaction_count=0),
            market=niche_market,
            db_manager=db_manager,
            channels=[second_channel],
            trades=server,
            poll_clock=clock,
        )
        # Act: resume polling.
        try:
            await asyncio.wait_for(second.start(), timeout=2.0)
            await run_until(lambda: second.stats.trades_processed >= 3)
            await run_until(lambda: len(server.requests) >= 8)
        finally:
            await asyncio.wait_for(second.stop(), timeout=2.0)

        _status = _required(second.poller).status
        # Assert
        assert first.stats.trades_processed == 1
        _rows = await persisted_assessments(async_engine)

    async def test_restart_delivers_every_missed_trade_once_and_replays_nothing_check_8(
        self,
        fake_redis: FakeAsyncRedis,
        unused_tcp_port: int,
        db_manager: DatabaseManager,
        async_engine: AsyncEngine,
        sample_trade_event: TradeEvent,
        niche_market: MarketMetadata,
    ) -> None:
        # Arrange
        clock = FakeClock(POLL_START)
        server = seeded_server(clock)
        first_channel = FakeAlertChannel("discord")
        first = await wire_pipeline(
            make_test_settings(alert_threshold=0.4, health_port=unused_tcp_port),
            redis=fake_redis,
            eth=FakeEth(transaction_count=0),
            market=niche_market,
            db_manager=db_manager,
            channels=[first_channel],
            trades=server,
            poll_clock=clock,
        )
        # Act: process and stop the first instance.
        try:
            await asyncio.wait_for(first.start(), timeout=2.0)
            await publish_after_first_poll(server, v2_row(pipeline_row(sample_trade_event, clock)))
            await run_until(lambda: len(first_channel.deliveries) >= 1)
        finally:
            await asyncio.wait_for(first.stop(), timeout=2.0)
        _boundary_at_stop = _required(first.poller).status.boundary_time

        # Arrange the missed observations and second instance.
        clock.advance(120)
        missed = [
            dict(pipeline_row(sample_trade_event, clock), timestamp=int(clock.now) - 30 + n)
            for n in range(3)
        ]
        for index, row in enumerate(missed):
            row["transactionHash"] = "0x" + f"{100 + index:064x}"
        server.publish(v2_row(missed[2]))
        server.publish(v2_row(missed[0]))
        server.publish(v2_row(missed[1]))
        second_channel = FakeAlertChannel("discord")
        second = await wire_pipeline(
            make_test_settings(alert_threshold=0.4, health_port=unused_tcp_port),
            redis=fake_redis,
            eth=FakeEth(transaction_count=0),
            market=niche_market,
            db_manager=db_manager,
            channels=[second_channel],
            trades=server,
            poll_clock=clock,
        )
        # Act: resume polling.
        try:
            await asyncio.wait_for(second.start(), timeout=2.0)
            await run_until(lambda: second.stats.trades_processed >= 3)
            await run_until(lambda: len(server.requests) >= 8)
        finally:
            await asyncio.wait_for(second.stop(), timeout=2.0)

        _status = _required(second.poller).status
        rows = await persisted_assessments(async_engine)
        # Assert
        assert sorted(row.trade_id for row in rows) == sorted(
            [trade_row(timestamp=0, transaction=9)["transactionHash"]]
            + [row["transactionHash"] for row in missed]
        )

    async def test_restart_delivers_every_missed_trade_once_and_replays_nothing_check_9(
        self,
        fake_redis: FakeAsyncRedis,
        unused_tcp_port: int,
        db_manager: DatabaseManager,
        async_engine: AsyncEngine,
        sample_trade_event: TradeEvent,
        niche_market: MarketMetadata,
    ) -> None:
        # Arrange
        clock = FakeClock(POLL_START)
        server = seeded_server(clock)
        first_channel = FakeAlertChannel("discord")
        first = await wire_pipeline(
            make_test_settings(alert_threshold=0.4, health_port=unused_tcp_port),
            redis=fake_redis,
            eth=FakeEth(transaction_count=0),
            market=niche_market,
            db_manager=db_manager,
            channels=[first_channel],
            trades=server,
            poll_clock=clock,
        )
        # Act: process and stop the first instance.
        try:
            await asyncio.wait_for(first.start(), timeout=2.0)
            await publish_after_first_poll(server, v2_row(pipeline_row(sample_trade_event, clock)))
            await run_until(lambda: len(first_channel.deliveries) >= 1)
        finally:
            await asyncio.wait_for(first.stop(), timeout=2.0)
        _boundary_at_stop = _required(first.poller).status.boundary_time

        # Arrange the missed observations and second instance.
        clock.advance(120)
        missed = [
            dict(pipeline_row(sample_trade_event, clock), timestamp=int(clock.now) - 30 + n)
            for n in range(3)
        ]
        for index, row in enumerate(missed):
            row["transactionHash"] = "0x" + f"{100 + index:064x}"
        server.publish(v2_row(missed[2]))
        server.publish(v2_row(missed[0]))
        server.publish(v2_row(missed[1]))
        second_channel = FakeAlertChannel("discord")
        second = await wire_pipeline(
            make_test_settings(alert_threshold=0.4, health_port=unused_tcp_port),
            redis=fake_redis,
            eth=FakeEth(transaction_count=0),
            market=niche_market,
            db_manager=db_manager,
            channels=[second_channel],
            trades=server,
            poll_clock=clock,
        )
        # Act: resume polling.
        try:
            await asyncio.wait_for(second.start(), timeout=2.0)
            await run_until(lambda: second.stats.trades_processed >= 3)
            await run_until(lambda: len(server.requests) >= 8)
        finally:
            await asyncio.wait_for(second.stop(), timeout=2.0)

        _status = _required(second.poller).status
        _rows = await persisted_assessments(async_engine)
        # Assert
        assert len(first_channel.deliveries) == 1

    async def test_restart_delivers_every_missed_trade_once_and_replays_nothing_check_10(
        self,
        fake_redis: FakeAsyncRedis,
        unused_tcp_port: int,
        db_manager: DatabaseManager,
        async_engine: AsyncEngine,
        sample_trade_event: TradeEvent,
        niche_market: MarketMetadata,
    ) -> None:
        # Arrange
        clock = FakeClock(POLL_START)
        server = seeded_server(clock)
        first_channel = FakeAlertChannel("discord")
        first = await wire_pipeline(
            make_test_settings(alert_threshold=0.4, health_port=unused_tcp_port),
            redis=fake_redis,
            eth=FakeEth(transaction_count=0),
            market=niche_market,
            db_manager=db_manager,
            channels=[first_channel],
            trades=server,
            poll_clock=clock,
        )
        # Act: process and stop the first instance.
        try:
            await asyncio.wait_for(first.start(), timeout=2.0)
            await publish_after_first_poll(server, v2_row(pipeline_row(sample_trade_event, clock)))
            await run_until(lambda: len(first_channel.deliveries) >= 1)
        finally:
            await asyncio.wait_for(first.stop(), timeout=2.0)
        _boundary_at_stop = _required(first.poller).status.boundary_time

        # Arrange the missed observations and second instance.
        clock.advance(120)
        missed = [
            dict(pipeline_row(sample_trade_event, clock), timestamp=int(clock.now) - 30 + n)
            for n in range(3)
        ]
        for index, row in enumerate(missed):
            row["transactionHash"] = "0x" + f"{100 + index:064x}"
        server.publish(v2_row(missed[2]))
        server.publish(v2_row(missed[0]))
        server.publish(v2_row(missed[1]))
        second_channel = FakeAlertChannel("discord")
        second = await wire_pipeline(
            make_test_settings(alert_threshold=0.4, health_port=unused_tcp_port),
            redis=fake_redis,
            eth=FakeEth(transaction_count=0),
            market=niche_market,
            db_manager=db_manager,
            channels=[second_channel],
            trades=server,
            poll_clock=clock,
        )
        # Act: resume polling.
        try:
            await asyncio.wait_for(second.start(), timeout=2.0)
            await run_until(lambda: second.stats.trades_processed >= 3)
            await run_until(lambda: len(server.requests) >= 8)
        finally:
            await asyncio.wait_for(second.stop(), timeout=2.0)

        status = _required(second.poller).status
        _rows = await persisted_assessments(async_engine)
        # Assert
        assert status.counts["emitted"] == 3


class TestWorkerSupervision:
    """Tests for background worker failure propagation (G-016, FR-006, SC-002)."""

    async def test_worker_crash_transitions_pipeline_to_error_and_fails_readiness_check_1(
        self,
        fake_redis: FakeAsyncRedis,
        unused_tcp_port: int,
    ) -> None:
        """When trade poller crashes, pipeline state becomes ERROR and readiness fails."""
        # Arrange
        from tests.fakes import terminal

        clock = FakeClock(POLL_START)
        server = FakeV2TradesServer(clock=clock)
        server.fail_next(terminal(401))

        settings = make_test_settings(health_port=unused_tcp_port)
        pipeline = await wire_pipeline(
            settings,
            redis=fake_redis,
            eth=FakeEth(),
            trades=server,
            poll_clock=clock,
        )
        # Act
        await pipeline.start()

        try:
            await run_until(lambda: pipeline.state is PipelineState.ERROR)
            # Assert
            assert pipeline.state is PipelineState.ERROR

            _ready_status, _, _components = await pipeline.check_readiness()
        finally:
            await pipeline.stop()

    async def test_worker_crash_transitions_pipeline_to_error_and_fails_readiness_check_2(
        self,
        fake_redis: FakeAsyncRedis,
        unused_tcp_port: int,
    ) -> None:
        """When trade poller crashes, pipeline state becomes ERROR and readiness fails."""
        # Arrange
        from tests.fakes import terminal

        clock = FakeClock(POLL_START)
        server = FakeV2TradesServer(clock=clock)
        server.fail_next(terminal(401))

        settings = make_test_settings(health_port=unused_tcp_port)
        pipeline = await wire_pipeline(
            settings,
            redis=fake_redis,
            eth=FakeEth(),
            trades=server,
            poll_clock=clock,
        )
        # Act
        await pipeline.start()

        try:
            await run_until(lambda: pipeline.state is PipelineState.ERROR)
            # Assert
            assert pipeline.stats.errors >= 1

            _ready_status, _, _components = await pipeline.check_readiness()
        finally:
            await pipeline.stop()

    async def test_worker_crash_transitions_pipeline_to_error_and_fails_readiness_check_3(
        self,
        fake_redis: FakeAsyncRedis,
        unused_tcp_port: int,
    ) -> None:
        """When trade poller crashes, pipeline state becomes ERROR and readiness fails."""
        # Arrange
        from tests.fakes import terminal

        clock = FakeClock(POLL_START)
        server = FakeV2TradesServer(clock=clock)
        server.fail_next(terminal(401))

        settings = make_test_settings(health_port=unused_tcp_port)
        pipeline = await wire_pipeline(
            settings,
            redis=fake_redis,
            eth=FakeEth(),
            trades=server,
            poll_clock=clock,
        )
        # Act
        await pipeline.start()

        try:
            await run_until(lambda: pipeline.state is PipelineState.ERROR)
            # Assert
            assert pipeline.health_monitor is not None

            _ready_status, _, _components = await pipeline.check_readiness()
        finally:
            await pipeline.stop()

    async def test_worker_crash_transitions_pipeline_to_error_and_fails_readiness_check_4(
        self,
        fake_redis: FakeAsyncRedis,
        unused_tcp_port: int,
    ) -> None:
        """When trade poller crashes, pipeline state becomes ERROR and readiness fails."""
        # Arrange
        from tests.fakes import terminal

        clock = FakeClock(POLL_START)
        server = FakeV2TradesServer(clock=clock)
        server.fail_next(terminal(401))

        settings = make_test_settings(health_port=unused_tcp_port)
        pipeline = await wire_pipeline(
            settings,
            redis=fake_redis,
            eth=FakeEth(),
            trades=server,
            poll_clock=clock,
        )
        # Act
        await pipeline.start()

        try:
            await run_until(lambda: pipeline.state is PipelineState.ERROR)

            ready_status, _, _components = await pipeline.check_readiness()
            # Assert
            assert ready_status is False
        finally:
            await pipeline.stop()

    async def test_worker_crash_transitions_pipeline_to_error_and_fails_readiness_check_5(
        self,
        fake_redis: FakeAsyncRedis,
        unused_tcp_port: int,
    ) -> None:
        """When trade poller crashes, pipeline state becomes ERROR and readiness fails."""
        # Arrange
        from tests.fakes import terminal

        clock = FakeClock(POLL_START)
        server = FakeV2TradesServer(clock=clock)
        server.fail_next(terminal(401))

        settings = make_test_settings(health_port=unused_tcp_port)
        pipeline = await wire_pipeline(
            settings,
            redis=fake_redis,
            eth=FakeEth(),
            trades=server,
            poll_clock=clock,
        )
        # Act
        await pipeline.start()

        try:
            await run_until(lambda: pipeline.state is PipelineState.ERROR)

            _ready_status, _, components = await pipeline.check_readiness()
            # Assert
            assert components.get("ingestion") == "down"
        finally:
            await pipeline.stop()

    async def test_worker_failure_during_startup_transitions_to_error_check_1(
        self, fake_redis: FakeAsyncRedis, unused_tcp_port: int
    ) -> None:
        """A terminal worker failure while still STARTING must reach ERROR, not stay hidden."""
        # Arrange
        pipeline = await wire_pipeline(
            make_test_settings(health_port=unused_tcp_port),
            redis=fake_redis,
            eth=FakeEth(),
            pipeline_type=_FailsDuringStartup,
        )

        # Act
        await pipeline.start()

        # Assert
        assert pipeline.state is PipelineState.ERROR
        await pipeline.stop()

    async def test_worker_failure_during_startup_transitions_to_error_check_2(
        self, fake_redis: FakeAsyncRedis, unused_tcp_port: int
    ) -> None:
        """A terminal worker failure while still STARTING must reach ERROR, not stay hidden."""
        # Arrange
        pipeline = await wire_pipeline(
            make_test_settings(health_port=unused_tcp_port),
            redis=fake_redis,
            eth=FakeEth(),
            pipeline_type=_FailsDuringStartup,
        )

        # Act
        await pipeline.start()

        # Assert
        assert pipeline.stats.errors == 1
        await pipeline.stop()

    async def test_worker_failure_during_startup_transitions_to_error_check_3(
        self, fake_redis: FakeAsyncRedis, unused_tcp_port: int
    ) -> None:
        """A terminal worker failure while still STARTING must reach ERROR, not stay hidden."""
        # Arrange
        pipeline = await wire_pipeline(
            make_test_settings(health_port=unused_tcp_port),
            redis=fake_redis,
            eth=FakeEth(),
            pipeline_type=_FailsDuringStartup,
        )

        # Act
        await pipeline.start()

        # Assert
        assert pipeline.stats.last_error == "terminal poller failure during startup"
        await pipeline.stop()


class _FailsDuringStartup(WiredPipeline):
    """Working fake whose trade poller fails terminally before startup completes."""

    async def _start_background_services(self) -> None:
        record_terminal_failure(
            self, "terminal poller failure during startup", DEFAULT_TERMINAL_WORKER
        )


async def _degraded_readiness_pipeline(
    redis: FakeAsyncRedis, db_manager: DatabaseManager
) -> Pipeline:
    pipeline = await stubbed_pipeline(
        redis, IngestionState.DEGRADED, "acquisition cycle failed: 503", db_manager=db_manager
    )
    pipeline.health_monitor.set_component_checker("database", _available_database)
    return pipeline


async def _available_database() -> ComponentStatus:
    return ComponentStatus(status="up")


class TestIngestionComponentTruthfulness:
    """Readiness gates on proven, recent successful acquisition; degraded and
    possible-data-loss states stay visible instead of being reported "up" (FR-002/003)."""

    async def test_degraded_poller_with_recent_success_maps_to_degraded_with_error_check_1(
        self, fake_redis: FakeAsyncRedis
    ) -> None:
        # Arrange
        pipeline = await stubbed_pipeline(
            fake_redis, IngestionState.DEGRADED, "acquisition cycle failed: 503"
        )

        # Act
        component = await ingestion_component(pipeline)

        # Assert
        assert component.status == "degraded"

    async def test_degraded_poller_with_recent_success_maps_to_degraded_with_error_check_2(
        self, fake_redis: FakeAsyncRedis
    ) -> None:
        # Arrange
        pipeline = await stubbed_pipeline(
            fake_redis, IngestionState.DEGRADED, "acquisition cycle failed: 503"
        )

        # Act
        component = await ingestion_component(pipeline)

        # Assert
        assert component.last_error == "acquisition cycle failed: 503"

    async def test_possible_data_loss_maps_to_degraded_with_state_fallback_error_check_1(
        self, fake_redis: FakeAsyncRedis
    ) -> None:
        # Arrange
        pipeline = await stubbed_pipeline(fake_redis, IngestionState.POSSIBLE_DATA_LOSS)

        # Act
        component = await ingestion_component(pipeline)

        # Assert
        assert component.status == "degraded"

    async def test_possible_data_loss_maps_to_degraded_with_state_fallback_error_check_2(
        self, fake_redis: FakeAsyncRedis
    ) -> None:
        # Arrange
        pipeline = await stubbed_pipeline(fake_redis, IngestionState.POSSIBLE_DATA_LOSS)

        # Act
        component = await ingestion_component(pipeline)

        # Assert
        assert component.last_error == "ingestion state: possible-data-loss"

    async def test_degraded_ingestion_keeps_readiness_but_is_reported_check_1(
        self, fake_redis: FakeAsyncRedis, db_manager: DatabaseManager
    ) -> None:
        """FR-002: readiness fails only for unavailable/terminal states; degraded is visible."""
        # Arrange
        pipeline = await _degraded_readiness_pipeline(fake_redis, db_manager)

        # Act
        ready_status, _reason, _components = await pipeline.check_readiness()

        # Assert
        assert ready_status is True

    async def test_degraded_ingestion_keeps_readiness_but_is_reported_check_2(
        self, fake_redis: FakeAsyncRedis, db_manager: DatabaseManager
    ) -> None:
        """FR-002: readiness fails only for unavailable/terminal states; degraded is visible."""
        # Arrange
        pipeline = await _degraded_readiness_pipeline(fake_redis, db_manager)

        # Act
        _ready_status, reason, _components = await pipeline.check_readiness()

        # Assert
        assert reason is None

    async def test_degraded_ingestion_keeps_readiness_but_is_reported_check_3(
        self, fake_redis: FakeAsyncRedis, db_manager: DatabaseManager
    ) -> None:
        """FR-002: readiness fails only for unavailable/terminal states; degraded is visible."""
        # Arrange
        pipeline = await _degraded_readiness_pipeline(fake_redis, db_manager)

        # Act
        _ready_status, _reason, components = await pipeline.check_readiness()

        # Assert
        assert components["ingestion"] == "degraded"

    async def test_degraded_readiness_setup_does_not_depend_on_database_latency(
        self,
        fake_redis: FakeAsyncRedis,
        db_manager: DatabaseManager,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        # Arrange
        async def stalled_database(_pipeline: Pipeline) -> ComponentStatus:
            await asyncio.Event().wait()
            return ComponentStatus(status="up")

        monkeypatch.setattr(Pipeline, "_check_database", stalled_database)
        pipeline = await _degraded_readiness_pipeline(fake_redis, db_manager)

        # Act
        ready, _, _ = await pipeline.check_readiness()

        # Assert
        assert ready is True

    async def test_running_poller_with_recent_success_still_reports_up_check_1(
        self, fake_redis: FakeAsyncRedis
    ) -> None:
        # Arrange
        pipeline = await stubbed_pipeline(fake_redis, IngestionState.RUNNING)

        # Act
        component = await ingestion_component(pipeline)

        # Assert
        assert component.status == "up"

    async def test_running_poller_with_recent_success_still_reports_up_check_2(
        self, fake_redis: FakeAsyncRedis
    ) -> None:
        # Arrange
        pipeline = await stubbed_pipeline(fake_redis, IngestionState.RUNNING)

        # Act
        component = await ingestion_component(pipeline)

        # Assert
        assert component.last_error is None

    async def test_successful_empty_page_counts_as_acquisition_and_is_up_check_1(
        self, fake_redis: FakeAsyncRedis, unused_tcp_port: int
    ) -> None:
        """A quiet market's empty page proves reachability; the source is up."""
        # Arrange
        clock = FakeClock(POLL_START)
        server = FakeV2TradesServer(clock=clock)
        pipeline = await wire_pipeline(
            make_test_settings(health_port=unused_tcp_port),
            redis=fake_redis,
            eth=FakeEth(),
            trades=server,
            poll_clock=clock,
        )
        poller = _required(pipeline.poller)
        # Assert the installed poller before exercising its lifecycle.
        assert poller is not None

        # Act
        await pipeline.start()
        try:
            await run_until(lambda: poller.seconds_since_last_success is not None)
            _component = await ingestion_component(pipeline)
        finally:
            await pipeline.stop()

    async def test_successful_empty_page_counts_as_acquisition_and_is_up_check_2(
        self, fake_redis: FakeAsyncRedis, unused_tcp_port: int
    ) -> None:
        """A quiet market's empty page proves reachability; the source is up."""
        # Arrange
        clock = FakeClock(POLL_START)
        server = FakeV2TradesServer(clock=clock)
        pipeline = await wire_pipeline(
            make_test_settings(health_port=unused_tcp_port),
            redis=fake_redis,
            eth=FakeEth(),
            trades=server,
            poll_clock=clock,
        )
        poller = _required(pipeline.poller)

        # Act
        await pipeline.start()
        try:
            await run_until(lambda: poller.seconds_since_last_success is not None)
            component = await ingestion_component(pipeline)
        finally:
            await pipeline.stop()

        # Assert
        assert component.status == "up"

    async def test_failed_acquisition_never_reports_acquisition_freshness_check_1(
        self, fake_redis: FakeAsyncRedis
    ) -> None:
        """The health monitor's acquisition time must come from a completed fetch,
        not from the request-start timestamp of a failed attempt."""
        from tests.fakes import server_error

        # Arrange
        clock = FakeClock(POLL_START)
        server = FakeV2TradesServer(clock=clock)
        server.fail_next(server_error(), times=8)
        pipeline = await wire_pipeline(
            make_test_settings(), redis=fake_redis, eth=FakeEth(), trades=server, poll_clock=clock
        )
        # Assert the installed poller before exercising its cycle.
        assert pipeline.poller is not None

        # Act
        await _required(pipeline.poller).run_cycle()
        _component = await ingestion_component(pipeline)

    async def test_failed_acquisition_never_reports_acquisition_freshness_check_2(
        self, fake_redis: FakeAsyncRedis
    ) -> None:
        """The health monitor's acquisition time must come from a completed fetch,
        not from the request-start timestamp of a failed attempt."""
        from tests.fakes import server_error

        # Arrange
        clock = FakeClock(POLL_START)
        server = FakeV2TradesServer(clock=clock)
        server.fail_next(server_error(), times=8)
        pipeline = await wire_pipeline(
            make_test_settings(), redis=fake_redis, eth=FakeEth(), trades=server, poll_clock=clock
        )

        # Act
        await _required(pipeline.poller).run_cycle()
        _component = await ingestion_component(pipeline)

        # Assert
        assert _required(pipeline.poller).state is IngestionState.DEGRADED

    async def test_failed_acquisition_never_reports_acquisition_freshness_check_3(
        self, fake_redis: FakeAsyncRedis
    ) -> None:
        """The health monitor's acquisition time must come from a completed fetch,
        not from the request-start timestamp of a failed attempt."""
        from tests.fakes import server_error

        # Arrange
        clock = FakeClock(POLL_START)
        server = FakeV2TradesServer(clock=clock)
        server.fail_next(server_error(), times=8)
        pipeline = await wire_pipeline(
            make_test_settings(), redis=fake_redis, eth=FakeEth(), trades=server, poll_clock=clock
        )

        # Act
        await _required(pipeline.poller).run_cycle()
        _component = await ingestion_component(pipeline)

        # Assert
        assert _required(pipeline.poller).status.last_acquisition_at is not None

    async def test_failed_acquisition_never_reports_acquisition_freshness_check_4(
        self, fake_redis: FakeAsyncRedis
    ) -> None:
        """The health monitor's acquisition time must come from a completed fetch,
        not from the request-start timestamp of a failed attempt."""
        from tests.fakes import server_error

        # Arrange
        clock = FakeClock(POLL_START)
        server = FakeV2TradesServer(clock=clock)
        server.fail_next(server_error(), times=8)
        pipeline = await wire_pipeline(
            make_test_settings(), redis=fake_redis, eth=FakeEth(), trades=server, poll_clock=clock
        )

        # Act
        await _required(pipeline.poller).run_cycle()
        _component = await ingestion_component(pipeline)

        # Assert
        assert pipeline.health_monitor.last_acquisition_time is None

    async def test_failed_acquisition_never_reports_acquisition_freshness_check_5(
        self, fake_redis: FakeAsyncRedis
    ) -> None:
        """The health monitor's acquisition time must come from a completed fetch,
        not from the request-start timestamp of a failed attempt."""
        from tests.fakes import server_error

        # Arrange
        clock = FakeClock(POLL_START)
        server = FakeV2TradesServer(clock=clock)
        server.fail_next(server_error(), times=8)
        pipeline = await wire_pipeline(
            make_test_settings(), redis=fake_redis, eth=FakeEth(), trades=server, poll_clock=clock
        )

        # Act
        await _required(pipeline.poller).run_cycle()
        component = await ingestion_component(pipeline)

        # Assert
        assert component.status == "down"


class TestReadinessRequiresSuccessfulAcquisition:
    """A running poller that has never reached the source, or whose last success is
    stale, is not ready: request start is not resource acquisition (FR-002)."""

    async def test_starting_poller_that_never_connected_is_down_check_1(
        self, fake_redis: FakeAsyncRedis
    ) -> None:
        # Arrange
        pipeline = await stubbed_pipeline(fake_redis, IngestionState.STARTING, age=None)

        # Act
        component = await ingestion_component(pipeline)

        # Assert
        assert component.status == "down"

    async def test_starting_poller_that_never_connected_is_down_check_2(
        self, fake_redis: FakeAsyncRedis
    ) -> None:
        # Arrange
        pipeline = await stubbed_pipeline(fake_redis, IngestionState.STARTING, age=None)

        # Act
        component = await ingestion_component(pipeline)

        # Assert
        assert "successful acquisition" in (component.last_error or "")

    async def test_degraded_poller_whose_first_request_failed_is_down_check_1(
        self, fake_redis: FakeAsyncRedis, db_manager: DatabaseManager
    ) -> None:
        """The round-4 reproduction: a first-request connection failure stayed ready."""
        # Arrange
        pipeline = await stubbed_pipeline(
            fake_redis,
            IngestionState.DEGRADED,
            "acquisition cycle failed: connection refused",
            None,
            db_manager,
        )

        # Act
        component = await ingestion_component(pipeline)
        _ready_status, _reason, _components = await pipeline.check_readiness()

        # Assert
        assert component.status == "down"

    async def test_degraded_poller_whose_first_request_failed_is_down_check_2(
        self, fake_redis: FakeAsyncRedis, db_manager: DatabaseManager
    ) -> None:
        """The round-4 reproduction: a first-request connection failure stayed ready."""
        # Arrange
        pipeline = await stubbed_pipeline(
            fake_redis,
            IngestionState.DEGRADED,
            "acquisition cycle failed: connection refused",
            None,
            db_manager,
        )

        # Act
        component = await ingestion_component(pipeline)
        _ready_status, _reason, _components = await pipeline.check_readiness()

        # Assert
        assert "connection refused" in (component.last_error or "")

    async def test_degraded_poller_whose_first_request_failed_is_down_check_3(
        self, fake_redis: FakeAsyncRedis, db_manager: DatabaseManager
    ) -> None:
        """The round-4 reproduction: a first-request connection failure stayed ready."""
        # Arrange
        pipeline = await stubbed_pipeline(
            fake_redis,
            IngestionState.DEGRADED,
            "acquisition cycle failed: connection refused",
            None,
            db_manager,
        )

        # Act
        _component = await ingestion_component(pipeline)
        ready_status, _reason, _components = await pipeline.check_readiness()

        # Assert
        assert ready_status is False

    async def test_degraded_poller_whose_first_request_failed_is_down_check_4(
        self, fake_redis: FakeAsyncRedis, db_manager: DatabaseManager
    ) -> None:
        """The round-4 reproduction: a first-request connection failure stayed ready."""
        # Arrange
        pipeline = await stubbed_pipeline(
            fake_redis,
            IngestionState.DEGRADED,
            "acquisition cycle failed: connection refused",
            None,
            db_manager,
        )

        # Act
        _component = await ingestion_component(pipeline)
        _ready_status, reason, _components = await pipeline.check_readiness()

        # Assert
        assert reason == "ingestion_worker_failed"

    async def test_degraded_poller_whose_first_request_failed_is_down_check_5(
        self, fake_redis: FakeAsyncRedis, db_manager: DatabaseManager
    ) -> None:
        """The round-4 reproduction: a first-request connection failure stayed ready."""
        # Arrange
        pipeline = await stubbed_pipeline(
            fake_redis,
            IngestionState.DEGRADED,
            "acquisition cycle failed: connection refused",
            None,
            db_manager,
        )

        # Act
        _component = await ingestion_component(pipeline)
        _ready_status, _reason, components = await pipeline.check_readiness()

        # Assert
        assert components["ingestion"] == "down"

    async def test_stale_success_is_down_even_while_state_says_running_check_1(
        self, fake_redis: FakeAsyncRedis
    ) -> None:
        # Arrange
        pipeline = await stubbed_pipeline(fake_redis, IngestionState.RUNNING, age=120.0)

        # Act
        component = await ingestion_component(pipeline)

        # Assert
        assert component.status == "down"

    async def test_stale_success_is_down_even_while_state_says_running_check_2(
        self, fake_redis: FakeAsyncRedis
    ) -> None:
        # Arrange
        pipeline = await stubbed_pipeline(fake_redis, IngestionState.RUNNING, age=120.0)

        # Act
        component = await ingestion_component(pipeline)

        # Assert
        assert "last successful acquisition" in (component.last_error or "")

    async def test_stale_success_degraded_source_is_down_not_degraded_check_1(
        self, fake_redis: FakeAsyncRedis
    ) -> None:
        """An unreachable DEGRADED source (stale success) is distinct from a
        progressing POSSIBLE_DATA_LOSS source (fresh success, covered above)."""
        # Arrange
        pipeline = await stubbed_pipeline(
            fake_redis, IngestionState.DEGRADED, "acquisition cycle failed: 503", 600.0
        )

        # Act
        component = await ingestion_component(pipeline)

        # Assert
        assert component.status == "down"

    async def test_stale_success_degraded_source_is_down_not_degraded_check_2(
        self, fake_redis: FakeAsyncRedis
    ) -> None:
        """An unreachable DEGRADED source (stale success) is distinct from a
        progressing POSSIBLE_DATA_LOSS source (fresh success, covered above)."""
        # Arrange
        pipeline = await stubbed_pipeline(
            fake_redis, IngestionState.DEGRADED, "acquisition cycle failed: 503", 600.0
        )

        # Act
        component = await ingestion_component(pipeline)

        # Assert
        assert "acquisition cycle failed: 503" in (component.last_error or "")


class _RowCountingChannel:
    """Channel that records how many assessment rows were durable at send time."""

    def __init__(self, name: str, engine: AsyncEngine) -> None:
        self.name = name
        self._engine = engine
        self.rows_at_send: list[int] = []

    async def send(self, alert: FormattedAlert) -> bool:
        _ = alert
        self.rows_at_send.append(len(await persisted_assessments(self._engine)))
        return True


class _ExplodingFormatter(AlertFormatter):
    """Formatter failure injection: the crash window between scoring and delivery."""

    def format(self, assessment: RiskAssessment) -> FormattedAlert:
        _ = assessment
        raise RuntimeError("formatter exploded")


class _FailFirstSessionsDatabaseManager(DatabaseManager):
    """A manager over the test engine that fails the first N session acquisitions."""

    def __init__(self, engine: AsyncEngine, failures: int) -> None:
        super().__init__(
            "postgresql+psycopg://tracker:unused@127.0.0.1:1/unit-tests", async_mode=True
        )
        self.attach_async_engine(engine)
        self.failures_remaining = failures

    @asynccontextmanager
    async def get_async_session(self) -> AsyncGenerator[AsyncSession, None]:
        if self.failures_remaining > 0:
            self.failures_remaining -= 1
            raise RuntimeError("database briefly unavailable")
        async with super().get_async_session() as session:
            yield session


class TestAssessmentDurabilityOrdering:
    """A qualifying assessment must be durable before any delivery work and can
    never be lost between computation and persistence (FR-012, round-4 finding 3)."""

    async def test_qualifying_assessment_is_persisted_before_delivery_attempt_check_1(
        self,
        fake_redis: FakeAsyncRedis,
        db_manager: DatabaseManager,
        async_engine: AsyncEngine,
        sample_trade_event: TradeEvent,
        niche_market: MarketMetadata,
    ) -> None:
        # Arrange
        channel = _RowCountingChannel("discord", async_engine)
        pipeline = await wire_pipeline(
            make_test_settings(alert_threshold=0.4),
            redis=fake_redis,
            eth=FakeEth(transaction_count=0),
            market=niche_market,
            db_manager=db_manager,
            channels=[channel],
        )

        # Act
        await pipeline.process_trade(sample_trade_event)

        # The pending row was already durable when the channel was contacted...
        # Assert
        assert channel.rows_at_send == [1]
        # ...and the same single row now carries the final delivery outcome.
        _rows = await persisted_assessments(async_engine)

    async def test_qualifying_assessment_is_persisted_before_delivery_attempt_check_2(
        self,
        fake_redis: FakeAsyncRedis,
        db_manager: DatabaseManager,
        async_engine: AsyncEngine,
        sample_trade_event: TradeEvent,
        niche_market: MarketMetadata,
    ) -> None:
        # Arrange
        channel = _RowCountingChannel("discord", async_engine)
        pipeline = await wire_pipeline(
            make_test_settings(alert_threshold=0.4),
            redis=fake_redis,
            eth=FakeEth(transaction_count=0),
            market=niche_market,
            db_manager=db_manager,
            channels=[channel],
        )

        # Act
        await pipeline.process_trade(sample_trade_event)

        # The pending row was already durable when the channel was contacted...
        # ...and the same single row now carries the final delivery outcome.
        rows = await persisted_assessments(async_engine)
        # Assert
        assert [row.delivery_disposition for row in rows] == ["delivered"]

    async def test_qualifying_assessment_is_persisted_before_delivery_attempt_check_3(
        self,
        fake_redis: FakeAsyncRedis,
        db_manager: DatabaseManager,
        async_engine: AsyncEngine,
        sample_trade_event: TradeEvent,
        niche_market: MarketMetadata,
    ) -> None:
        # Arrange
        channel = _RowCountingChannel("discord", async_engine)
        pipeline = await wire_pipeline(
            make_test_settings(alert_threshold=0.4),
            redis=fake_redis,
            eth=FakeEth(transaction_count=0),
            market=niche_market,
            db_manager=db_manager,
            channels=[channel],
        )

        # Act
        await pipeline.process_trade(sample_trade_event)

        # The pending row was already durable when the channel was contacted...
        # ...and the same single row now carries the final delivery outcome.
        _rows = await persisted_assessments(async_engine)
        # Assert
        assert pipeline.stats.errors == 0

    async def test_formatter_failure_does_not_lose_the_assessment_check_1(
        self,
        fake_redis: FakeAsyncRedis,
        db_manager: DatabaseManager,
        async_engine: AsyncEngine,
        sample_trade_event: TradeEvent,
        niche_market: MarketMetadata,
    ) -> None:
        """The round-4 reproduction: a formatter exception used to leave persist_calls=0."""
        # Arrange
        channel = FakeAlertChannel("discord")
        pipeline = await wire_pipeline(
            make_test_settings(alert_threshold=0.4),
            redis=fake_redis,
            eth=FakeEth(transaction_count=0),
            market=niche_market,
            db_manager=db_manager,
            channels=[channel],
            substitutes=Substitutes(formatter=_ExplodingFormatter()),
        )

        # Act
        await pipeline.process_trade(sample_trade_event)

        rows = await persisted_assessments(async_engine)
        # Assert
        assert len(rows) == 1
        # No delivery outcome exists yet, so the row truthfully stays unrecorded.

    async def test_formatter_failure_does_not_lose_the_assessment_check_2(
        self,
        fake_redis: FakeAsyncRedis,
        db_manager: DatabaseManager,
        async_engine: AsyncEngine,
        sample_trade_event: TradeEvent,
        niche_market: MarketMetadata,
    ) -> None:
        """The round-4 reproduction: a formatter exception used to leave persist_calls=0."""
        # Arrange
        channel = FakeAlertChannel("discord")
        pipeline = await wire_pipeline(
            make_test_settings(alert_threshold=0.4),
            redis=fake_redis,
            eth=FakeEth(transaction_count=0),
            market=niche_market,
            db_manager=db_manager,
            channels=[channel],
            substitutes=Substitutes(formatter=_ExplodingFormatter()),
        )

        # Act
        await pipeline.process_trade(sample_trade_event)

        rows = await persisted_assessments(async_engine)
        # Assert
        assert rows[0].should_alert is True
        # No delivery outcome exists yet, so the row truthfully stays unrecorded.

    async def test_formatter_failure_does_not_lose_the_assessment_check_3(
        self,
        fake_redis: FakeAsyncRedis,
        db_manager: DatabaseManager,
        async_engine: AsyncEngine,
        sample_trade_event: TradeEvent,
        niche_market: MarketMetadata,
    ) -> None:
        """The round-4 reproduction: a formatter exception used to leave persist_calls=0."""
        # Arrange
        channel = FakeAlertChannel("discord")
        pipeline = await wire_pipeline(
            make_test_settings(alert_threshold=0.4),
            redis=fake_redis,
            eth=FakeEth(transaction_count=0),
            market=niche_market,
            db_manager=db_manager,
            channels=[channel],
            substitutes=Substitutes(formatter=_ExplodingFormatter()),
        )

        # Act
        await pipeline.process_trade(sample_trade_event)

        rows = await persisted_assessments(async_engine)
        # No delivery outcome exists yet, so the row truthfully stays unrecorded.
        # Assert
        assert rows[0].delivery_disposition == "unrecorded"

    async def test_formatter_failure_does_not_lose_the_assessment_check_4(
        self,
        fake_redis: FakeAsyncRedis,
        db_manager: DatabaseManager,
        async_engine: AsyncEngine,
        sample_trade_event: TradeEvent,
        niche_market: MarketMetadata,
    ) -> None:
        """The round-4 reproduction: a formatter exception used to leave persist_calls=0."""
        # Arrange
        channel = FakeAlertChannel("discord")
        pipeline = await wire_pipeline(
            make_test_settings(alert_threshold=0.4),
            redis=fake_redis,
            eth=FakeEth(transaction_count=0),
            market=niche_market,
            db_manager=db_manager,
            channels=[channel],
            substitutes=Substitutes(formatter=_ExplodingFormatter()),
        )

        # Act
        await pipeline.process_trade(sample_trade_event)

        _rows = await persisted_assessments(async_engine)
        # No delivery outcome exists yet, so the row truthfully stays unrecorded.
        # Assert
        assert channel.deliveries == []

    async def test_formatter_failure_does_not_lose_the_assessment_check_5(
        self,
        fake_redis: FakeAsyncRedis,
        db_manager: DatabaseManager,
        async_engine: AsyncEngine,
        sample_trade_event: TradeEvent,
        niche_market: MarketMetadata,
    ) -> None:
        """The round-4 reproduction: a formatter exception used to leave persist_calls=0."""
        # Arrange
        channel = FakeAlertChannel("discord")
        pipeline = await wire_pipeline(
            make_test_settings(alert_threshold=0.4),
            redis=fake_redis,
            eth=FakeEth(transaction_count=0),
            market=niche_market,
            db_manager=db_manager,
            channels=[channel],
            substitutes=Substitutes(formatter=_ExplodingFormatter()),
        )

        # Act
        await pipeline.process_trade(sample_trade_event)

        _rows = await persisted_assessments(async_engine)
        # No delivery outcome exists yet, so the row truthfully stays unrecorded.
        # Assert
        assert pipeline.stats.errors == 1

    async def test_formatter_failure_does_not_lose_the_assessment_check_6(
        self,
        fake_redis: FakeAsyncRedis,
        db_manager: DatabaseManager,
        async_engine: AsyncEngine,
        sample_trade_event: TradeEvent,
        niche_market: MarketMetadata,
    ) -> None:
        """The round-4 reproduction: a formatter exception used to leave persist_calls=0."""
        # Arrange
        channel = FakeAlertChannel("discord")
        pipeline = await wire_pipeline(
            make_test_settings(alert_threshold=0.4),
            redis=fake_redis,
            eth=FakeEth(transaction_count=0),
            market=niche_market,
            db_manager=db_manager,
            channels=[channel],
            substitutes=Substitutes(formatter=_ExplodingFormatter()),
        )

        # Act
        await pipeline.process_trade(sample_trade_event)

        _rows = await persisted_assessments(async_engine)
        # No delivery outcome exists yet, so the row truthfully stays unrecorded.
        # Assert
        assert "formatter exploded" in (pipeline.stats.last_error or "")

    async def test_initial_persist_failure_is_observable_and_recovered_after_delivery_check_1(
        self,
        fake_redis: FakeAsyncRedis,
        async_engine: AsyncEngine,
        sample_trade_event: TradeEvent,
        niche_market: MarketMetadata,
    ) -> None:
        """FR-013: the pending write failing must not block delivery, must be counted,
        and the post-delivery write must still produce the durable record."""
        # Arrange
        channel = FakeAlertChannel("discord")
        # The first two sessions serve the wallet/funding write and the pending
        # assessment write; both fail, then the database recovers.
        flaky = _FailFirstSessionsDatabaseManager(async_engine, failures=2)
        pipeline = await wire_pipeline(
            make_test_settings(alert_threshold=0.4),
            redis=fake_redis,
            eth=FakeEth(transaction_count=0),
            market=niche_market,
            db_manager=flaky,
            channels=[channel],
        )

        # Act
        await pipeline.process_trade(sample_trade_event)

        # Assert
        assert len(channel.deliveries) == 1
        _rows = await persisted_assessments(async_engine)

    async def test_initial_persist_failure_is_observable_and_recovered_after_delivery_check_2(
        self,
        fake_redis: FakeAsyncRedis,
        async_engine: AsyncEngine,
        sample_trade_event: TradeEvent,
        niche_market: MarketMetadata,
    ) -> None:
        """FR-013: the pending write failing must not block delivery, must be counted,
        and the post-delivery write must still produce the durable record."""
        # Arrange
        channel = FakeAlertChannel("discord")
        # The first two sessions serve the wallet/funding write and the pending
        # assessment write; both fail, then the database recovers.
        flaky = _FailFirstSessionsDatabaseManager(async_engine, failures=2)
        pipeline = await wire_pipeline(
            make_test_settings(alert_threshold=0.4),
            redis=fake_redis,
            eth=FakeEth(transaction_count=0),
            market=niche_market,
            db_manager=flaky,
            channels=[channel],
        )

        # Act
        await pipeline.process_trade(sample_trade_event)

        # Assert
        assert pipeline.stats.errors == 1
        _rows = await persisted_assessments(async_engine)

    async def test_initial_persist_failure_is_observable_and_recovered_after_delivery_check_3(
        self,
        fake_redis: FakeAsyncRedis,
        async_engine: AsyncEngine,
        sample_trade_event: TradeEvent,
        niche_market: MarketMetadata,
    ) -> None:
        """FR-013: the pending write failing must not block delivery, must be counted,
        and the post-delivery write must still produce the durable record."""
        # Arrange
        channel = FakeAlertChannel("discord")
        # The first two sessions serve the wallet/funding write and the pending
        # assessment write; both fail, then the database recovers.
        flaky = _FailFirstSessionsDatabaseManager(async_engine, failures=2)
        pipeline = await wire_pipeline(
            make_test_settings(alert_threshold=0.4),
            redis=fake_redis,
            eth=FakeEth(transaction_count=0),
            market=niche_market,
            db_manager=flaky,
            channels=[channel],
        )

        # Act
        await pipeline.process_trade(sample_trade_event)

        # Assert
        assert "Failed to persist risk assessment" in (pipeline.stats.last_error or "")
        _rows = await persisted_assessments(async_engine)

    async def test_initial_persist_failure_is_observable_and_recovered_after_delivery_check_4(
        self,
        fake_redis: FakeAsyncRedis,
        async_engine: AsyncEngine,
        sample_trade_event: TradeEvent,
        niche_market: MarketMetadata,
    ) -> None:
        """FR-013: the pending write failing must not block delivery, must be counted,
        and the post-delivery write must still produce the durable record."""
        # Arrange
        channel = FakeAlertChannel("discord")
        # The first two sessions serve the wallet/funding write and the pending
        # assessment write; both fail, then the database recovers.
        flaky = _FailFirstSessionsDatabaseManager(async_engine, failures=2)
        pipeline = await wire_pipeline(
            make_test_settings(alert_threshold=0.4),
            redis=fake_redis,
            eth=FakeEth(transaction_count=0),
            market=niche_market,
            db_manager=flaky,
            channels=[channel],
        )

        # Act
        await pipeline.process_trade(sample_trade_event)

        rows = await persisted_assessments(async_engine)
        # Assert
        assert [row.delivery_disposition for row in rows] == ["delivered"]


class TestProcessingErrorVisibility:
    """Per-trade processing failures must be visible in the detailed health report (FR-003)."""

    async def test_pipeline_wires_stats_last_error_into_health_body(self) -> None:
        # Arrange
        pipeline = Pipeline(make_test_settings())
        pipeline.stats.last_error = "scoring failed for trade t-42"

        # Act
        monitor = pipeline.health_monitor
        await monitor.start_http_server(port=0)
        try:
            port = monitor.http_addresses[0][1]
            async with (
                aiohttp.ClientSession() as session,
                session.get(f"http://127.0.0.1:{port}/health") as response,
            ):
                body = await response.json()
        finally:
            await monitor.stop_http_server()

        # Assert
        assert body["last_error"] == "scoring failed for trade t-42"


async def test_repeated_trade_is_delivered_once(
    fake_redis: FakeAsyncRedis, sample_trade_event: TradeEvent, niche_market: MarketMetadata
) -> None:
    # Arrange
    channel = FakeAlertChannel("discord")
    pipeline = await wire_pipeline(
        make_test_settings(alert_threshold=0.4, persist_assessments=False),
        redis=fake_redis,
        eth=FakeEth(transaction_count=0),
        market=niche_market,
        channels=[channel],
    )

    # Act
    await pipeline.process_trade(sample_trade_event)
    await pipeline.process_trade(sample_trade_event)

    # Assert
    assert len(channel.deliveries) == 1


async def test_repeated_trade_does_not_warn_about_duplicate_dispatch(
    fake_redis: FakeAsyncRedis,
    sample_trade_event: TradeEvent,
    niche_market: MarketMetadata,
    caplog: pytest.LogCaptureFixture,
) -> None:
    # Arrange
    import logging

    channel = FakeAlertChannel("discord")
    pipeline = await wire_pipeline(
        make_test_settings(alert_threshold=0.4, persist_assessments=False),
        redis=fake_redis,
        eth=FakeEth(transaction_count=0),
        market=niche_market,
        channels=[channel],
    )

    # Act
    with caplog.at_level(logging.WARNING, logger="polymarket_insider_tracker.pipeline"):
        await pipeline.process_trade(sample_trade_event)
        await pipeline.process_trade(sample_trade_event)

    # Assert
    assert not any("Alert dispatch disposition=duplicate" in r.getMessage() for r in caplog.records)
