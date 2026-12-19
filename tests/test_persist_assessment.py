"""Tests for risk-assessment persistence in the pipeline.

Every assessment is persisted through the real ``RiskScorer`` and ``RiskAssessmentRepository``
regardless of whether it alerts, and a persistence failure never blocks an authorized alert.
"""

from __future__ import annotations

import json
import logging

import pytest
from fakeredis import FakeAsyncRedis
from sqlalchemy.ext.asyncio import AsyncEngine

from polymarket_insider_tracker.config import Settings
from polymarket_insider_tracker.ingestor.models import TradeEvent
from polymarket_insider_tracker.pipeline import Pipeline
from polymarket_insider_tracker.storage.database import DatabaseManager
from polymarket_insider_tracker.storage.models import RiskAssessmentModel
from polymarket_insider_tracker.storage.repos import RiskAssessmentDTO, RiskAssessmentRepository
from tests.fakes import FakeAlertChannel, FakeEth, make_test_settings, wire_pipeline
from tests.integration._journey_harness import make_sample_trade_event, market_for_trade
from tests.integration._journey_harness import persisted_assessments as _persisted_rows

UNREACHABLE_DATABASE_URL = "postgresql+psycopg://tracker:unused@127.0.0.1:1/unreachable"


@pytest.fixture
def test_settings() -> Settings:
    """Settings that persist assessments and alert at 0.8."""
    return make_test_settings(persist_assessments=True, alert_threshold=0.8)


@pytest.fixture
def sample_trade() -> TradeEvent:
    return make_sample_trade_event()


@pytest.fixture
async def below_threshold_result(
    test_settings: Settings,
    fake_redis: FakeAsyncRedis,
    db_manager: DatabaseManager,
    async_engine: AsyncEngine,
    sample_trade: TradeEvent,
) -> tuple[list[RiskAssessmentModel], FakeAlertChannel, Pipeline]:
    # Arrange
    channel = FakeAlertChannel("discord")
    pipeline = await wire_pipeline(
        test_settings,
        redis=fake_redis,
        eth=FakeEth(transaction_count=2),
        market=market_for_trade(sample_trade, "politics"),
        db_manager=db_manager,
        channels=[channel],
    )
    # Act
    await pipeline.process_trade(sample_trade)
    return await _persisted_rows(async_engine), channel, pipeline


@pytest.fixture
async def persistence_failure_result(
    fake_redis: FakeAsyncRedis,
    sample_trade: TradeEvent,
    caplog: pytest.LogCaptureFixture,
) -> tuple[FakeAlertChannel, Pipeline]:
    # Arrange
    unreachable_db = DatabaseManager(UNREACHABLE_DATABASE_URL, async_mode=True)
    channel = FakeAlertChannel("discord")
    pipeline = await wire_pipeline(
        make_test_settings(persist_assessments=True, alert_threshold=0.1),
        redis=fake_redis,
        eth=FakeEth(transaction_count=2),
        market=market_for_trade(sample_trade, "science"),
        db_manager=unreachable_db,
        channels=[channel],
    )
    # Act
    try:
        with caplog.at_level(logging.WARNING):
            await pipeline.process_trade(sample_trade)
    finally:
        await unreachable_db.dispose_async()
    return channel, pipeline


class TestPersistAssessment:
    async def test_persistence_failure_reports_reason(
        self,
        fake_redis: FakeAsyncRedis,
        db_manager: DatabaseManager,
        sample_trade: TradeEvent,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        # Arrange
        async def fail_insert(
            self: RiskAssessmentRepository, dto: RiskAssessmentDTO
        ) -> RiskAssessmentDTO:
            _ = self, dto
            raise RuntimeError("assessment storage unavailable")

        monkeypatch.setattr(RiskAssessmentRepository, "insert", fail_insert)
        pipeline = await wire_pipeline(
            make_test_settings(persist_assessments=True, alert_threshold=0.1),
            redis=fake_redis,
            eth=FakeEth(transaction_count=2),
            market=market_for_trade(sample_trade, "science"),
            db_manager=db_manager,
            channels=[FakeAlertChannel("discord")],
        )

        # Act
        await pipeline.process_trade(sample_trade)

        # Assert
        assert "assessment storage unavailable" in caplog.text

    async def test_delivery_update_failure_reports_reason(
        self,
        fake_redis: FakeAsyncRedis,
        db_manager: DatabaseManager,
        sample_trade: TradeEvent,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        # Arrange
        async def fail_update(
            self: RiskAssessmentRepository,
            assessment_id: str,
            *,
            delivery_disposition: str,
            delivery_channels: str | None,
            dry_run: bool,
        ) -> bool:
            _ = self, assessment_id, delivery_disposition, delivery_channels, dry_run
            raise RuntimeError("delivery update unavailable")

        monkeypatch.setattr(RiskAssessmentRepository, "update_delivery", fail_update)
        pipeline = await wire_pipeline(
            make_test_settings(persist_assessments=True, alert_threshold=0.1),
            redis=fake_redis,
            eth=FakeEth(transaction_count=2),
            market=market_for_trade(sample_trade, "science"),
            db_manager=db_manager,
            channels=[FakeAlertChannel("discord")],
        )

        # Act
        await pipeline.process_trade(sample_trade)

        # Assert
        assert "delivery update unavailable" in caplog.text

    async def test_delivered_channel_status_is_persisted(
        self,
        fake_redis: FakeAsyncRedis,
        db_manager: DatabaseManager,
        async_engine: AsyncEngine,
        sample_trade: TradeEvent,
    ) -> None:
        # Arrange
        pipeline = await wire_pipeline(
            make_test_settings(persist_assessments=True, alert_threshold=0.1),
            redis=fake_redis,
            eth=FakeEth(transaction_count=2),
            market=market_for_trade(sample_trade, "science"),
            db_manager=db_manager,
            channels=[FakeAlertChannel("discord")],
        )

        # Act
        await pipeline.process_trade(sample_trade)
        rows = await _persisted_rows(async_engine)

        # Assert
        assert json.loads(rows[0].delivery_channels or "null") == {"discord": "delivered"}

    def test_below_threshold_row_count(
        self, below_threshold_result: tuple[list[RiskAssessmentModel], FakeAlertChannel, Pipeline]
    ) -> None:
        # Arrange: the fixture supplies the pipeline and its dependencies.
        # Act: the fixture processes the trade before this test runs.
        rows, _, _ = below_threshold_result
        # Assert
        assert len(rows) == 1

    def test_below_threshold_trade_id(
        self,
        below_threshold_result: tuple[list[RiskAssessmentModel], FakeAlertChannel, Pipeline],
        sample_trade: TradeEvent,
    ) -> None:
        # Arrange: the fixture supplies the pipeline and its dependencies.
        # Act: the fixture processes the trade before this test runs.
        rows, _, _ = below_threshold_result
        # Assert
        assert rows[0].trade_id == sample_trade.trade_id

    def test_below_threshold_wallet_address(
        self,
        below_threshold_result: tuple[list[RiskAssessmentModel], FakeAlertChannel, Pipeline],
        sample_trade: TradeEvent,
    ) -> None:
        # Arrange: the fixture supplies the pipeline and its dependencies.
        # Act: the fixture processes the trade before this test runs.
        rows, _, _ = below_threshold_result
        # Assert
        assert rows[0].wallet_address == sample_trade.wallet_address.lower()

    def test_below_threshold_should_not_alert(
        self, below_threshold_result: tuple[list[RiskAssessmentModel], FakeAlertChannel, Pipeline]
    ) -> None:
        # Arrange: the fixture supplies the pipeline and its dependencies.
        # Act: the fixture processes the trade before this test runs.
        rows, _, _ = below_threshold_result
        # Assert
        assert rows[0].should_alert is False

    def test_below_threshold_weighted_score(
        self, below_threshold_result: tuple[list[RiskAssessmentModel], FakeAlertChannel, Pipeline]
    ) -> None:
        # Arrange: the fixture supplies the pipeline and its dependencies.
        # Act: the fixture processes the trade before this test runs.
        rows, _, _ = below_threshold_result
        # G1: wallet confidence is recorded but does not score.
        # Assert
        assert float(rows[0].weighted_score) == 0.0

    def test_below_threshold_wallet_confidence_is_recorded(
        self, below_threshold_result: tuple[list[RiskAssessmentModel], FakeAlertChannel, Pipeline]
    ) -> None:
        # Arrange: the fixture supplies the pipeline and its dependencies.
        # Act: the fixture processes the trade before this test runs.
        rows, _, _ = below_threshold_result
        # Assert
        assert rows[0].fresh_wallet_confidence is not None

    def test_below_threshold_wallet_confidence_value(
        self, below_threshold_result: tuple[list[RiskAssessmentModel], FakeAlertChannel, Pipeline]
    ) -> None:
        # Arrange: the fixture supplies the pipeline and its dependencies.
        # Act: the fixture processes the trade before this test runs.
        rows, _, _ = below_threshold_result
        # Assert
        assert abs(float(str(rows[0].fresh_wallet_confidence)) - 0.5) < 1e-3

    def test_below_threshold_recorded_threshold(
        self, below_threshold_result: tuple[list[RiskAssessmentModel], FakeAlertChannel, Pipeline]
    ) -> None:
        # Arrange: the fixture supplies the pipeline and its dependencies.
        # Act: the fixture processes the trade before this test runs.
        rows, _, _ = below_threshold_result
        # Assert
        assert abs(float(rows[0].threshold_at_eval) - 0.8) < 1e-3

    def test_below_threshold_no_deliveries(
        self, below_threshold_result: tuple[list[RiskAssessmentModel], FakeAlertChannel, Pipeline]
    ) -> None:
        # Arrange: the fixture supplies the pipeline and its dependencies.
        # Act: the fixture processes the trade before this test runs.
        _, channel, _ = below_threshold_result
        # Assert
        assert channel.deliveries == []

    def test_below_threshold_no_alerts_sent(
        self, below_threshold_result: tuple[list[RiskAssessmentModel], FakeAlertChannel, Pipeline]
    ) -> None:
        # Arrange: the fixture supplies the pipeline and its dependencies.
        # Act: the fixture processes the trade before this test runs.
        _, _, pipeline = below_threshold_result
        # Assert
        assert pipeline.stats.alerts_sent == 0

    @pytest.mark.usefixtures("persistence_failure_result")
    def test_persistence_failure_is_logged(self, caplog: pytest.LogCaptureFixture) -> None:
        # Arrange: the fixture supplies the pipeline and its dependencies.
        # Act: the fixture processes the trade before this test runs.
        # Assert
        assert any(
            "Failed to persist risk assessment" in record.getMessage()
            for record in caplog.get_records("setup")
        )

    def test_persistence_failure_still_delivers_to_wallet(
        self,
        persistence_failure_result: tuple[FakeAlertChannel, Pipeline],
        sample_trade: TradeEvent,
    ) -> None:
        # Arrange: the fixture supplies the pipeline and its dependencies.
        # Act: the fixture processes the trade before this test runs.
        channel, _ = persistence_failure_result
        # Assert
        assert [alert.links["wallet"] for alert in channel.deliveries] == [
            f"https://polygonscan.com/address/{sample_trade.wallet_address}"
        ]

    def test_persistence_failure_delivery_score(
        self, persistence_failure_result: tuple[FakeAlertChannel, Pipeline]
    ) -> None:
        # Arrange: the fixture supplies the pipeline and its dependencies.
        # Act: the fixture processes the trade before this test runs.
        channel, _ = persistence_failure_result
        # Size-only 0.2 x (0.35 + 0.25).
        # Assert
        assert "Risk Score: 0.12" in channel.deliveries[0].body

    def test_persistence_failure_counts_alert(
        self, persistence_failure_result: tuple[FakeAlertChannel, Pipeline]
    ) -> None:
        # Arrange: the fixture supplies the pipeline and its dependencies.
        # Act: the fixture processes the trade before this test runs.
        _, pipeline = persistence_failure_result
        # Assert
        assert pipeline.stats.alerts_sent == 1
