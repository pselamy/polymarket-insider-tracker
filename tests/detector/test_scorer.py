"""Tests for composite risk scorer."""

import inspect
import json
from collections.abc import MutableMapping
from dataclasses import replace
from decimal import Decimal

import pytest
from fakeredis import FakeAsyncRedis

from polymarket_insider_tracker.detector.models import (
    SCORING_ALGORITHM_VERSION,
    FreshWalletSignal,
    RiskAssessment,
    SizeAnomalySignal,
)
from polymarket_insider_tracker.detector.scorer import (
    DEFAULT_ALERT_THRESHOLD,
    DEFAULT_WEIGHTS,
    RiskScorer,
    SignalBundle,
    quantize_score_value,
)
from polymarket_insider_tracker.ingestor.models import MarketMetadata, Token, TradeEvent
from polymarket_insider_tracker.profiler.models import WalletProfile
from tests.batch_trades import indexed_trades
from tests.closeness import is_close
from tests.fakes.redis_await import key_count

# ============================================================================
# Fixtures
# ============================================================================


@pytest.fixture
def sample_metadata() -> MarketMetadata:
    """Create sample market metadata."""
    return MarketMetadata(
        condition_id="market_abc123",
        question="Will it rain tomorrow?",
        description="Weather prediction market",
        tokens=(Token(token_id="token_123", outcome="Yes", price=Decimal("0.65")),),
        category="science",
    )


# ============================================================================
# SignalBundle Tests
# ============================================================================


class TestSignalBundle:
    """Tests for the SignalBundle dataclass."""

    def test_bundle_with_no_signals_case_1(self, sample_trade: TradeEvent) -> None:
        """Test bundle with only trade, no signals."""
        # Arrange
        # Act
        bundle = SignalBundle(trade_event=sample_trade)

        # Assert
        assert bundle.trade_event == sample_trade

    def test_bundle_with_no_signals_case_2(self, sample_trade: TradeEvent) -> None:
        """Test bundle with only trade, no signals."""
        # Arrange
        # Act
        bundle = SignalBundle(trade_event=sample_trade)

        # Assert
        assert bundle.fresh_wallet_signal is None

    def test_bundle_with_no_signals_case_3(self, sample_trade: TradeEvent) -> None:
        """Test bundle with only trade, no signals."""
        # Arrange
        # Act
        bundle = SignalBundle(trade_event=sample_trade)

        # Assert
        assert bundle.size_anomaly_signal is None

    def test_bundle_with_no_signals_case_4(self, sample_trade: TradeEvent) -> None:
        """Test bundle with only trade, no signals."""
        # Arrange
        # Act
        bundle = SignalBundle(trade_event=sample_trade)

        # Assert
        assert bundle.wallet_address == sample_trade.wallet_address

    def test_bundle_with_no_signals_case_5(self, sample_trade: TradeEvent) -> None:
        """Test bundle with only trade, no signals."""
        # Arrange
        # Act
        bundle = SignalBundle(trade_event=sample_trade)

        # Assert
        assert bundle.market_id == sample_trade.market_id

    def test_bundle_with_fresh_wallet_signal_case_1(
        self,
        sample_trade: TradeEvent,
        fresh_wallet_signal: FreshWalletSignal,
    ) -> None:
        """Test bundle with fresh wallet signal."""
        # Arrange
        # Act
        bundle = SignalBundle(
            trade_event=sample_trade,
            fresh_wallet_signal=fresh_wallet_signal,
        )

        # Assert
        assert bundle.fresh_wallet_signal == fresh_wallet_signal

    def test_bundle_with_fresh_wallet_signal_case_2(
        self,
        sample_trade: TradeEvent,
        fresh_wallet_signal: FreshWalletSignal,
    ) -> None:
        """Test bundle with fresh wallet signal."""
        # Arrange
        # Act
        bundle = SignalBundle(
            trade_event=sample_trade,
            fresh_wallet_signal=fresh_wallet_signal,
        )

        # Assert
        assert bundle.size_anomaly_signal is None

    def test_bundle_with_all_signals_case_1(
        self,
        sample_trade: TradeEvent,
        fresh_wallet_signal: FreshWalletSignal,
        size_anomaly_signal: SizeAnomalySignal,
    ) -> None:
        """Test bundle with all signal types."""
        # Arrange
        # Act
        bundle = SignalBundle(
            trade_event=sample_trade,
            fresh_wallet_signal=fresh_wallet_signal,
            size_anomaly_signal=size_anomaly_signal,
        )

        # Assert
        assert bundle.fresh_wallet_signal == fresh_wallet_signal

    def test_bundle_with_all_signals_case_2(
        self,
        sample_trade: TradeEvent,
        fresh_wallet_signal: FreshWalletSignal,
        size_anomaly_signal: SizeAnomalySignal,
    ) -> None:
        """Test bundle with all signal types."""
        # Arrange
        # Act
        bundle = SignalBundle(
            trade_event=sample_trade,
            fresh_wallet_signal=fresh_wallet_signal,
            size_anomaly_signal=size_anomaly_signal,
        )

        # Assert
        assert bundle.size_anomaly_signal == size_anomaly_signal


# ============================================================================
# RiskAssessment Tests
# ============================================================================


class TestRiskAssessment:
    """Tests for the RiskAssessment dataclass."""

    def test_assessment_creation_case_1(self, sample_trade: TradeEvent) -> None:
        """Test basic assessment creation."""
        # Arrange
        # Act
        assessment = RiskAssessment(
            trade_event=sample_trade,
            wallet_address=sample_trade.wallet_address,
            market_id=sample_trade.market_id,
            fresh_wallet_signal=None,
            size_anomaly_signal=None,
            signals_triggered=0,
            weighted_score=0.0,
            should_alert=False,
        )

        # Assert
        assert assessment.trade_event == sample_trade

    def test_assessment_creation_case_2(self, sample_trade: TradeEvent) -> None:
        """Test basic assessment creation."""
        # Arrange
        # Act
        assessment = RiskAssessment(
            trade_event=sample_trade,
            wallet_address=sample_trade.wallet_address,
            market_id=sample_trade.market_id,
            fresh_wallet_signal=None,
            size_anomaly_signal=None,
            signals_triggered=0,
            weighted_score=0.0,
            should_alert=False,
        )

        # Assert
        assert assessment.signals_triggered == 0

    def test_assessment_creation_case_3(self, sample_trade: TradeEvent) -> None:
        """Test basic assessment creation."""
        # Arrange
        # Act
        assessment = RiskAssessment(
            trade_event=sample_trade,
            wallet_address=sample_trade.wallet_address,
            market_id=sample_trade.market_id,
            fresh_wallet_signal=None,
            size_anomaly_signal=None,
            signals_triggered=0,
            weighted_score=0.0,
            should_alert=False,
        )

        # Assert
        assert assessment.weighted_score == 0.0

    def test_assessment_creation_case_4(self, sample_trade: TradeEvent) -> None:
        """Test basic assessment creation."""
        # Arrange
        # Act
        assessment = RiskAssessment(
            trade_event=sample_trade,
            wallet_address=sample_trade.wallet_address,
            market_id=sample_trade.market_id,
            fresh_wallet_signal=None,
            size_anomaly_signal=None,
            signals_triggered=0,
            weighted_score=0.0,
            should_alert=False,
        )

        # Assert
        assert assessment.should_alert is False

    def test_assessment_creation_case_5(self, sample_trade: TradeEvent) -> None:
        """Test basic assessment creation."""
        # Arrange
        # Act
        assessment = RiskAssessment(
            trade_event=sample_trade,
            wallet_address=sample_trade.wallet_address,
            market_id=sample_trade.market_id,
            fresh_wallet_signal=None,
            size_anomaly_signal=None,
            signals_triggered=0,
            weighted_score=0.0,
            should_alert=False,
        )

        # Assert
        assert assessment.assessment_id is not None

    def test_assessment_creation_case_6(self, sample_trade: TradeEvent) -> None:
        """Test basic assessment creation."""
        # Arrange
        # Act
        assessment = RiskAssessment(
            trade_event=sample_trade,
            wallet_address=sample_trade.wallet_address,
            market_id=sample_trade.market_id,
            fresh_wallet_signal=None,
            size_anomaly_signal=None,
            signals_triggered=0,
            weighted_score=0.0,
            should_alert=False,
        )

        # Assert
        assert assessment.timestamp is not None

    def test_is_high_risk_case_1(self, sample_trade: TradeEvent) -> None:
        """Test is_high_risk property."""
        # Arrange
        high_risk = RiskAssessment(
            trade_event=sample_trade,
            wallet_address=sample_trade.wallet_address,
            market_id=sample_trade.market_id,
            fresh_wallet_signal=None,
            size_anomaly_signal=None,
            signals_triggered=1,
            weighted_score=0.70,
            should_alert=True,
        )
        # Act
        RiskAssessment(
            trade_event=sample_trade,
            wallet_address=sample_trade.wallet_address,
            market_id=sample_trade.market_id,
            fresh_wallet_signal=None,
            size_anomaly_signal=None,
            signals_triggered=1,
            weighted_score=0.69,
            should_alert=True,
        )

        # Assert
        assert high_risk.is_high_risk is True

    def test_is_high_risk_case_2(self, sample_trade: TradeEvent) -> None:
        """Test is_high_risk property."""
        # Arrange
        RiskAssessment(
            trade_event=sample_trade,
            wallet_address=sample_trade.wallet_address,
            market_id=sample_trade.market_id,
            fresh_wallet_signal=None,
            size_anomaly_signal=None,
            signals_triggered=1,
            weighted_score=0.70,
            should_alert=True,
        )
        # Act
        low_risk = RiskAssessment(
            trade_event=sample_trade,
            wallet_address=sample_trade.wallet_address,
            market_id=sample_trade.market_id,
            fresh_wallet_signal=None,
            size_anomaly_signal=None,
            signals_triggered=1,
            weighted_score=0.69,
            should_alert=True,
        )

        # Assert
        assert low_risk.is_high_risk is False

    def test_is_very_high_risk_case_1(self, sample_trade: TradeEvent) -> None:
        """Test is_very_high_risk property."""
        # Arrange
        very_high = RiskAssessment(
            trade_event=sample_trade,
            wallet_address=sample_trade.wallet_address,
            market_id=sample_trade.market_id,
            fresh_wallet_signal=None,
            size_anomaly_signal=None,
            signals_triggered=2,
            weighted_score=0.85,
            should_alert=True,
        )
        # Act
        RiskAssessment(
            trade_event=sample_trade,
            wallet_address=sample_trade.wallet_address,
            market_id=sample_trade.market_id,
            fresh_wallet_signal=None,
            size_anomaly_signal=None,
            signals_triggered=2,
            weighted_score=0.84,
            should_alert=True,
        )

        # Assert
        assert very_high.is_very_high_risk is True

    def test_is_very_high_risk_case_2(self, sample_trade: TradeEvent) -> None:
        """Test is_very_high_risk property."""
        # Arrange
        RiskAssessment(
            trade_event=sample_trade,
            wallet_address=sample_trade.wallet_address,
            market_id=sample_trade.market_id,
            fresh_wallet_signal=None,
            size_anomaly_signal=None,
            signals_triggered=2,
            weighted_score=0.85,
            should_alert=True,
        )
        # Act
        high = RiskAssessment(
            trade_event=sample_trade,
            wallet_address=sample_trade.wallet_address,
            market_id=sample_trade.market_id,
            fresh_wallet_signal=None,
            size_anomaly_signal=None,
            signals_triggered=2,
            weighted_score=0.84,
            should_alert=True,
        )

        # Assert
        assert high.is_very_high_risk is False

    def test_to_dict_case_1(
        self,
        sample_trade: TradeEvent,
        fresh_wallet_signal: FreshWalletSignal,
    ) -> None:
        """Test to_dict serialization."""
        # Arrange
        assessment = RiskAssessment(
            trade_event=sample_trade,
            wallet_address=sample_trade.wallet_address,
            market_id=sample_trade.market_id,
            fresh_wallet_signal=fresh_wallet_signal,
            size_anomaly_signal=None,
            signals_triggered=1,
            weighted_score=0.65,
            should_alert=True,
        )

        # Act
        result = assessment.to_dict()

        # Assert
        assert result["wallet_address"] == sample_trade.wallet_address

    def test_to_dict_case_2(
        self,
        sample_trade: TradeEvent,
        fresh_wallet_signal: FreshWalletSignal,
    ) -> None:
        """Test to_dict serialization."""
        # Arrange
        assessment = RiskAssessment(
            trade_event=sample_trade,
            wallet_address=sample_trade.wallet_address,
            market_id=sample_trade.market_id,
            fresh_wallet_signal=fresh_wallet_signal,
            size_anomaly_signal=None,
            signals_triggered=1,
            weighted_score=0.65,
            should_alert=True,
        )

        # Act
        result = assessment.to_dict()

        # Assert
        assert result["market_id"] == sample_trade.market_id

    def test_to_dict_case_3(
        self,
        sample_trade: TradeEvent,
        fresh_wallet_signal: FreshWalletSignal,
    ) -> None:
        """Test to_dict serialization."""
        # Arrange
        assessment = RiskAssessment(
            trade_event=sample_trade,
            wallet_address=sample_trade.wallet_address,
            market_id=sample_trade.market_id,
            fresh_wallet_signal=fresh_wallet_signal,
            size_anomaly_signal=None,
            signals_triggered=1,
            weighted_score=0.65,
            should_alert=True,
        )

        # Act
        result = assessment.to_dict()

        # Assert
        assert result["signals_triggered"] == 1

    def test_to_dict_case_4(
        self,
        sample_trade: TradeEvent,
        fresh_wallet_signal: FreshWalletSignal,
    ) -> None:
        """Test to_dict serialization."""
        # Arrange
        assessment = RiskAssessment(
            trade_event=sample_trade,
            wallet_address=sample_trade.wallet_address,
            market_id=sample_trade.market_id,
            fresh_wallet_signal=fresh_wallet_signal,
            size_anomaly_signal=None,
            signals_triggered=1,
            weighted_score=0.65,
            should_alert=True,
        )

        # Act
        result = assessment.to_dict()

        # Assert
        assert result["weighted_score"] == 0.65

    def test_to_dict_case_5(
        self,
        sample_trade: TradeEvent,
        fresh_wallet_signal: FreshWalletSignal,
    ) -> None:
        """Test to_dict serialization."""
        # Arrange
        assessment = RiskAssessment(
            trade_event=sample_trade,
            wallet_address=sample_trade.wallet_address,
            market_id=sample_trade.market_id,
            fresh_wallet_signal=fresh_wallet_signal,
            size_anomaly_signal=None,
            signals_triggered=1,
            weighted_score=0.65,
            should_alert=True,
        )

        # Act
        result = assessment.to_dict()

        # Assert
        assert result["should_alert"] is True

    def test_to_dict_case_6(
        self,
        sample_trade: TradeEvent,
        fresh_wallet_signal: FreshWalletSignal,
    ) -> None:
        """Test to_dict serialization."""
        # Arrange
        assessment = RiskAssessment(
            trade_event=sample_trade,
            wallet_address=sample_trade.wallet_address,
            market_id=sample_trade.market_id,
            fresh_wallet_signal=fresh_wallet_signal,
            size_anomaly_signal=None,
            signals_triggered=1,
            weighted_score=0.65,
            should_alert=True,
        )

        # Act
        result = assessment.to_dict()

        # Assert
        assert result["has_fresh_wallet_signal"] is True

    def test_to_dict_case_7(
        self,
        sample_trade: TradeEvent,
        fresh_wallet_signal: FreshWalletSignal,
    ) -> None:
        """Test to_dict serialization."""
        # Arrange
        assessment = RiskAssessment(
            trade_event=sample_trade,
            wallet_address=sample_trade.wallet_address,
            market_id=sample_trade.market_id,
            fresh_wallet_signal=fresh_wallet_signal,
            size_anomaly_signal=None,
            signals_triggered=1,
            weighted_score=0.65,
            should_alert=True,
        )

        # Act
        result = assessment.to_dict()

        # Assert
        assert result["has_size_anomaly_signal"] is False

    def test_to_dict_case_8(
        self,
        sample_trade: TradeEvent,
        fresh_wallet_signal: FreshWalletSignal,
    ) -> None:
        """Test to_dict serialization."""
        # Arrange
        assessment = RiskAssessment(
            trade_event=sample_trade,
            wallet_address=sample_trade.wallet_address,
            market_id=sample_trade.market_id,
            fresh_wallet_signal=fresh_wallet_signal,
            size_anomaly_signal=None,
            signals_triggered=1,
            weighted_score=0.65,
            should_alert=True,
        )

        # Act
        result = assessment.to_dict()

        # Assert
        assert result["fresh_wallet_confidence"] == 0.8

    def test_to_dict_case_9(
        self,
        sample_trade: TradeEvent,
        fresh_wallet_signal: FreshWalletSignal,
    ) -> None:
        """Test to_dict serialization."""
        # Arrange
        assessment = RiskAssessment(
            trade_event=sample_trade,
            wallet_address=sample_trade.wallet_address,
            market_id=sample_trade.market_id,
            fresh_wallet_signal=fresh_wallet_signal,
            size_anomaly_signal=None,
            signals_triggered=1,
            weighted_score=0.65,
            should_alert=True,
        )

        # Act
        result = assessment.to_dict()

        # Assert
        assert result["size_anomaly_confidence"] is None


# ============================================================================
# RiskScorer Initialization Tests
# ============================================================================


class TestRiskScorerInit:
    """Tests for RiskScorer initialization."""

    def test_constructor_excludes_redis_parameters(self) -> None:
        # Arrange
        removed = {"redis", "key_prefix"}

        # Act
        parameters = inspect.signature(RiskScorer).parameters

        # Assert
        assert removed.isdisjoint(parameters)

    def test_default_initialization(self) -> None:
        """Test scorer initializes with default values."""
        # Arrange
        # Act
        scorer = RiskScorer()

        # Assert
        assert scorer.alert_threshold == DEFAULT_ALERT_THRESHOLD

    def test_custom_configuration(self) -> None:
        """Test scorer with a custom threshold."""
        # Arrange
        # Act
        scorer = RiskScorer(alert_threshold=0.7)

        # Assert
        assert scorer.alert_threshold == 0.7


# ============================================================================
# Weighted Score Calculation Tests
# ============================================================================


class TestWeightedScoreCalculation:
    """Tests for weighted score calculation."""

    def test_no_signals_zero_score_case_1(self, sample_trade: TradeEvent) -> None:
        """Test score is zero when no signals present."""
        # Arrange
        scorer = RiskScorer()
        bundle = SignalBundle(trade_event=sample_trade)

        # Act
        score, _ = scorer.calculate_weighted_score(bundle)

        # Assert
        assert score == 0.0

    def test_no_signals_zero_score_case_2(self, sample_trade: TradeEvent) -> None:
        """Test score is zero when no signals present."""
        # Arrange
        scorer = RiskScorer()
        bundle = SignalBundle(trade_event=sample_trade)

        # Act
        _, count = scorer.calculate_weighted_score(bundle)

        # Assert
        assert count == 0

    def test_fresh_wallet_only_case_1(
        self,
        sample_trade: TradeEvent,
        fresh_wallet_signal: FreshWalletSignal,
    ) -> None:
        """G1: a wallet signal alone is recorded evidence and scores nothing (was 0.32)."""
        # Arrange
        scorer = RiskScorer()
        bundle = SignalBundle(
            trade_event=sample_trade,
            fresh_wallet_signal=fresh_wallet_signal,
        )

        # Act
        score, _ = scorer.calculate_weighted_score(bundle)

        # Assert
        assert score == 0.0

    def test_fresh_wallet_only_case_2(
        self,
        sample_trade: TradeEvent,
        fresh_wallet_signal: FreshWalletSignal,
    ) -> None:
        """G1: a wallet signal alone is recorded evidence and scores nothing (was 0.32)."""
        # Arrange
        scorer = RiskScorer()
        bundle = SignalBundle(
            trade_event=sample_trade,
            fresh_wallet_signal=fresh_wallet_signal,
        )

        # Act
        _, count = scorer.calculate_weighted_score(bundle)

        # Assert
        assert count == 0

    def test_size_anomaly_only_case_1(
        self,
        sample_trade: TradeEvent,
        size_anomaly_signal: SizeAnomalySignal,
    ) -> None:
        """Test score with only size anomaly signal."""
        # Arrange
        scorer = RiskScorer()
        bundle = SignalBundle(
            trade_event=sample_trade,
            size_anomaly_signal=size_anomaly_signal,
        )

        score, _ = scorer.calculate_weighted_score(bundle)

        # 0.7 confidence * 0.35 weight + 0.7 * 0.25 niche weight = 0.42
        # Act
        expected = 0.7 * DEFAULT_WEIGHTS["size_anomaly"] + 0.7 * DEFAULT_WEIGHTS["niche_market"]
        # Assert
        assert is_close(score, expected)

    def test_size_anomaly_only_case_2(
        self,
        sample_trade: TradeEvent,
        size_anomaly_signal: SizeAnomalySignal,
    ) -> None:
        """Test score with only size anomaly signal."""
        # Arrange
        scorer = RiskScorer()
        bundle = SignalBundle(
            trade_event=sample_trade,
            size_anomaly_signal=size_anomaly_signal,
        )

        _, count = scorer.calculate_weighted_score(bundle)

        # 0.7 confidence * 0.35 weight + 0.7 * 0.25 niche weight = 0.42
        # Act
        # Assert
        assert count == 1

    def test_size_anomaly_non_niche(
        self,
        sample_trade: TradeEvent,
        sample_metadata: MarketMetadata,
    ) -> None:
        """Test size anomaly without niche bonus."""
        # Arrange
        signal = SizeAnomalySignal(
            trade_event=sample_trade,
            market_metadata=sample_metadata,
            volume_impact=0.10,
            book_impact=0.15,
            is_niche_market=False,
            confidence=0.7,
            factors={},
        )
        scorer = RiskScorer()
        bundle = SignalBundle(
            trade_event=sample_trade,
            size_anomaly_signal=signal,
        )

        score, _ = scorer.calculate_weighted_score(bundle)

        # 0.7 * 0.35 = 0.245 (no niche bonus)
        # Act
        expected = 0.7 * DEFAULT_WEIGHTS["size_anomaly"]
        # Assert
        assert is_close(score, expected)

    def test_wallet_signal_adds_no_bonus_while_the_group_is_non_scoring_case_1(
        self,
        sample_trade: TradeEvent,
        fresh_wallet_signal: FreshWalletSignal,
        size_anomaly_signal: SizeAnomalySignal,
    ) -> None:
        """G1: a wallet signal beside a size signal changes nothing (was 0.888, bonus 1.2)."""
        # Arrange
        scorer = RiskScorer()
        bundle = SignalBundle(
            trade_event=sample_trade,
            fresh_wallet_signal=fresh_wallet_signal,
            size_anomaly_signal=size_anomaly_signal,
        )

        score, _ = scorer.calculate_weighted_score(bundle)

        # Act
        expected = 0.7 * DEFAULT_WEIGHTS["size_anomaly"] + 0.7 * DEFAULT_WEIGHTS["niche_market"]
        # Assert
        assert is_close(score, expected)

    def test_wallet_signal_adds_no_bonus_while_the_group_is_non_scoring_case_2(
        self,
        sample_trade: TradeEvent,
        fresh_wallet_signal: FreshWalletSignal,
        size_anomaly_signal: SizeAnomalySignal,
    ) -> None:
        """G1: a wallet signal beside a size signal changes nothing (was 0.888, bonus 1.2)."""
        # Arrange
        scorer = RiskScorer()
        bundle = SignalBundle(
            trade_event=sample_trade,
            fresh_wallet_signal=fresh_wallet_signal,
            size_anomaly_signal=size_anomaly_signal,
        )

        _, count = scorer.calculate_weighted_score(bundle)

        # Act
        # Assert
        assert count == 1

    def test_full_confidence_size_score_is_the_size_ceiling_without_wallet_inflation_case_1(
        self,
        sample_trade: TradeEvent,
        sample_wallet_profile: WalletProfile,
        sample_metadata: MarketMetadata,
    ) -> None:
        """G1: full confidence on both signals scores 0.6, not the capped 1.0 it did before."""
        # Create high confidence signals
        # Arrange
        fresh_signal = FreshWalletSignal(
            trade_event=sample_trade,
            wallet_profile=sample_wallet_profile,
            confidence=1.0,
            factors={},
        )
        size_signal = SizeAnomalySignal(
            trade_event=sample_trade,
            market_metadata=sample_metadata,
            volume_impact=0.10,
            book_impact=0.15,
            is_niche_market=True,
            confidence=1.0,
            factors={},
        )

        scorer = RiskScorer()
        bundle = SignalBundle(
            trade_event=sample_trade,
            fresh_wallet_signal=fresh_signal,
            size_anomaly_signal=size_signal,
        )

        # Act
        score, _ = scorer.calculate_weighted_score(bundle)

        # Assert
        assert score == 0.6  # 1.0 * (0.35 + 0.25), no wallet term, no bonus

    def test_full_confidence_size_score_is_the_size_ceiling_without_wallet_inflation_case_2(
        self,
        sample_trade: TradeEvent,
        sample_wallet_profile: WalletProfile,
        sample_metadata: MarketMetadata,
    ) -> None:
        """G1: full confidence on both signals scores 0.6, not the capped 1.0 it did before."""
        # Create high confidence signals
        # Arrange
        fresh_signal = FreshWalletSignal(
            trade_event=sample_trade,
            wallet_profile=sample_wallet_profile,
            confidence=1.0,
            factors={},
        )
        size_signal = SizeAnomalySignal(
            trade_event=sample_trade,
            market_metadata=sample_metadata,
            volume_impact=0.10,
            book_impact=0.15,
            is_niche_market=True,
            confidence=1.0,
            factors={},
        )

        scorer = RiskScorer()
        bundle = SignalBundle(
            trade_event=sample_trade,
            fresh_wallet_signal=fresh_signal,
            size_anomaly_signal=size_signal,
        )

        # Act
        _, count = scorer.calculate_weighted_score(bundle)

        # Assert
        assert count == 1


# ============================================================================
# Assess Method Tests
# ============================================================================


class TestAssessMethod:
    """Tests for the assess method."""

    @pytest.mark.asyncio
    async def test_assess_triggers_alert_case_1(
        self,
        sample_trade: TradeEvent,
        fresh_wallet_signal: FreshWalletSignal,
        size_anomaly_signal: SizeAnomalySignal,
    ) -> None:
        """An operator override at or below the size ceiling still alerts (D2 R0)."""
        # Arrange
        scorer = RiskScorer(alert_threshold=0.4)
        bundle = SignalBundle(
            trade_event=sample_trade,
            fresh_wallet_signal=fresh_wallet_signal,
            size_anomaly_signal=size_anomaly_signal,
        )

        # Act
        assessment = await scorer.assess(bundle)

        # Assert
        assert assessment.should_alert is True

    @pytest.mark.asyncio
    async def test_assess_triggers_alert_case_2(
        self,
        sample_trade: TradeEvent,
        fresh_wallet_signal: FreshWalletSignal,
        size_anomaly_signal: SizeAnomalySignal,
    ) -> None:
        """An operator override at or below the size ceiling still alerts (D2 R0)."""
        # Arrange
        scorer = RiskScorer(alert_threshold=0.4)
        bundle = SignalBundle(
            trade_event=sample_trade,
            fresh_wallet_signal=fresh_wallet_signal,
            size_anomaly_signal=size_anomaly_signal,
        )

        # Act
        assessment = await scorer.assess(bundle)

        # Assert
        assert assessment.signals_triggered == 1

    @pytest.mark.asyncio
    async def test_assess_triggers_alert_case_3(
        self,
        sample_trade: TradeEvent,
        fresh_wallet_signal: FreshWalletSignal,
        size_anomaly_signal: SizeAnomalySignal,
    ) -> None:
        """An operator override at or below the size ceiling still alerts (D2 R0)."""
        # Arrange
        scorer = RiskScorer(alert_threshold=0.4)
        bundle = SignalBundle(
            trade_event=sample_trade,
            fresh_wallet_signal=fresh_wallet_signal,
            size_anomaly_signal=size_anomaly_signal,
        )

        # Act
        assessment = await scorer.assess(bundle)

        # Assert
        assert assessment.weighted_score == 0.42

    @pytest.mark.asyncio
    async def test_assess_triggers_alert_case_4(
        self,
        sample_trade: TradeEvent,
        fresh_wallet_signal: FreshWalletSignal,
        size_anomaly_signal: SizeAnomalySignal,
    ) -> None:
        """An operator override at or below the size ceiling still alerts (D2 R0)."""
        # Arrange
        scorer = RiskScorer(alert_threshold=0.4)
        bundle = SignalBundle(
            trade_event=sample_trade,
            fresh_wallet_signal=fresh_wallet_signal,
            size_anomaly_signal=size_anomaly_signal,
        )

        # Act
        await scorer.assess(bundle)

        # Assert
        assert RiskScorer().scoring_config != scorer.scoring_config

    @pytest.mark.asyncio
    async def test_assess_no_alert_below_threshold_case_1(self, sample_trade: TradeEvent) -> None:
        """Test assess does not alert for low-risk trades."""
        # Arrange
        scorer = RiskScorer()
        bundle = SignalBundle(trade_event=sample_trade)

        # Act
        assessment = await scorer.assess(bundle)

        # Assert
        assert assessment.should_alert is False

    @pytest.mark.asyncio
    async def test_assess_no_alert_below_threshold_case_2(self, sample_trade: TradeEvent) -> None:
        """Test assess does not alert for low-risk trades."""
        # Arrange
        scorer = RiskScorer()
        bundle = SignalBundle(trade_event=sample_trade)

        # Act
        assessment = await scorer.assess(bundle)

        # Assert
        assert assessment.signals_triggered == 0

    @pytest.mark.asyncio
    async def test_assess_no_alert_below_threshold_case_3(self, sample_trade: TradeEvent) -> None:
        """Test assess does not alert for low-risk trades."""
        # Arrange
        scorer = RiskScorer()
        bundle = SignalBundle(trade_event=sample_trade)

        # Act
        assessment = await scorer.assess(bundle)

        # Assert
        assert assessment.weighted_score == 0.0

    @pytest.mark.asyncio
    async def test_assess_decides_at_persisted_precision_at_alert_boundary_case_1(
        self,
        sample_trade: TradeEvent,
        size_anomaly_signal: SizeAnomalySignal,
    ) -> None:
        """The decision uses the NUMERIC(4,3) precision that is persisted, so the stored
        score, threshold, and should_alert can never contradict each other (FR-012).

        This replaces the earlier float-artifact pin (score 0.7999999999999999, no alert):
        that behavior stored 0.800 >= 0.800 with should_alert False, which the durable
        record could not explain or replay.
        """
        # Arrange
        bundle = SignalBundle(
            trade_event=sample_trade,
            size_anomaly_signal=replace(
                size_anomaly_signal,
                confidence=0.6666666666666666,
                is_niche_market=True,
            ),
        )

        # Act
        assessment = await RiskScorer(alert_threshold=0.4).assess(bundle)

        # Assert
        assert assessment.weighted_score == 0.4

    @pytest.mark.asyncio
    async def test_assess_decides_at_persisted_precision_at_alert_boundary_case_2(
        self,
        sample_trade: TradeEvent,
        size_anomaly_signal: SizeAnomalySignal,
    ) -> None:
        """The decision uses the NUMERIC(4,3) precision that is persisted, so the stored
        score, threshold, and should_alert can never contradict each other (FR-012).

        This replaces the earlier float-artifact pin (score 0.7999999999999999, no alert):
        that behavior stored 0.800 >= 0.800 with should_alert False, which the durable
        record could not explain or replay.
        """
        # Arrange
        bundle = SignalBundle(
            trade_event=sample_trade,
            size_anomaly_signal=replace(
                size_anomaly_signal,
                confidence=0.6666666666666666,
                is_niche_market=True,
            ),
        )

        # Act
        assessment = await RiskScorer(alert_threshold=0.4).assess(bundle)

        # Assert
        assert assessment.should_alert is True

    @pytest.mark.asyncio
    async def test_assess_decides_at_persisted_precision_at_alert_boundary_case_3(
        self,
        sample_trade: TradeEvent,
        size_anomaly_signal: SizeAnomalySignal,
    ) -> None:
        """The decision uses the NUMERIC(4,3) precision that is persisted, so the stored
        score, threshold, and should_alert can never contradict each other (FR-012).

        This replaces the earlier float-artifact pin (score 0.7999999999999999, no alert):
        that behavior stored 0.800 >= 0.800 with should_alert False, which the durable
        record could not explain or replay.
        """
        # Arrange
        bundle = SignalBundle(
            trade_event=sample_trade,
            size_anomaly_signal=replace(
                size_anomaly_signal,
                confidence=0.6666666666666666,
                is_niche_market=True,
            ),
        )

        assessment = await RiskScorer(alert_threshold=0.4).assess(bundle)

        stored_score = Decimal(str(assessment.weighted_score))
        # Act
        stored_threshold = Decimal(str(round(0.4, 3)))
        # Assert
        assert assessment.should_alert is (stored_score >= stored_threshold)

    @pytest.mark.asyncio
    async def test_assess_decides_at_persisted_precision_at_alert_boundary_case_4(
        self,
        fake_redis: FakeAsyncRedis,
        sample_trade: TradeEvent,
        size_anomaly_signal: SizeAnomalySignal,
    ) -> None:
        """The decision uses the NUMERIC(4,3) precision that is persisted, so the stored
        score, threshold, and should_alert can never contradict each other (FR-012).

        This replaces the earlier float-artifact pin (score 0.7999999999999999, no alert):
        that behavior stored 0.800 >= 0.800 with should_alert False, which the durable
        record could not explain or replay.
        """
        # Arrange
        bundle = SignalBundle(
            trade_event=sample_trade,
            size_anomaly_signal=replace(
                size_anomaly_signal,
                confidence=0.6666666666666666,
                is_niche_market=True,
            ),
        )

        assessment = await RiskScorer(alert_threshold=0.4).assess(bundle)

        Decimal(str(assessment.weighted_score))
        # Act
        Decimal(str(round(0.4, 3)))
        # Assert
        assert await key_count(fake_redis) == 0

    @pytest.mark.asyncio
    async def test_assessment_replays_exactly_from_persisted_precision_inputs(
        self,
        sample_trade: TradeEvent,
        fresh_wallet_signal: FreshWalletSignal,
        size_anomaly_signal: SizeAnomalySignal,
    ) -> None:
        """Recomputing from quantized confidences and the pinned default weights must
        reproduce the stored score exactly (constitution IV: explain or replay)."""
        # Arrange
        size_conf = 0.6512345678901
        bundle = SignalBundle(
            trade_event=sample_trade,
            fresh_wallet_signal=fresh_wallet_signal,
            size_anomaly_signal=replace(
                size_anomaly_signal, confidence=size_conf, is_niche_market=True
            ),
        )

        assessment = await RiskScorer().assess(bundle)

        quantum = Decimal("0.001")
        stored_size = quantize_score_value(size_conf)
        replayed = stored_size * Decimal(
            str(DEFAULT_WEIGHTS["size_anomaly"])
        ) + stored_size * Decimal(str(DEFAULT_WEIGHTS["niche_market"]))
        # Act
        replayed = min(replayed, Decimal(1)).quantize(quantum)

        # Assert
        assert Decimal(str(assessment.weighted_score)) == replayed

    @pytest.mark.asyncio
    async def test_assess_does_not_deduplicate_or_touch_redis_case_1(
        self,
        sample_trade: TradeEvent,
        fresh_wallet_signal: FreshWalletSignal,
        size_anomaly_signal: SizeAnomalySignal,
    ) -> None:
        """Test that RiskScorer evaluates risk only, does not deduplicate, and writes zero Redis keys."""
        # Arrange
        scorer = RiskScorer(alert_threshold=0.4)
        bundle = SignalBundle(
            trade_event=sample_trade,
            fresh_wallet_signal=fresh_wallet_signal,
            size_anomaly_signal=size_anomaly_signal,
        )

        assessment1 = await scorer.assess(bundle)
        # Act
        await scorer.assess(bundle)

        # Assert
        assert assessment1.should_alert is True

    @pytest.mark.asyncio
    async def test_assess_does_not_deduplicate_or_touch_redis_case_2(
        self,
        sample_trade: TradeEvent,
        fresh_wallet_signal: FreshWalletSignal,
        size_anomaly_signal: SizeAnomalySignal,
    ) -> None:
        """Test that RiskScorer evaluates risk only, does not deduplicate, and writes zero Redis keys."""
        # Arrange
        scorer = RiskScorer(alert_threshold=0.4)
        bundle = SignalBundle(
            trade_event=sample_trade,
            fresh_wallet_signal=fresh_wallet_signal,
            size_anomaly_signal=size_anomaly_signal,
        )

        await scorer.assess(bundle)
        # Act
        assessment2 = await scorer.assess(bundle)

        # Assert
        assert assessment2.should_alert is True

    @pytest.mark.asyncio
    async def test_assess_does_not_deduplicate_or_touch_redis_case_3(
        self,
        fake_redis: FakeAsyncRedis,
        sample_trade: TradeEvent,
        fresh_wallet_signal: FreshWalletSignal,
        size_anomaly_signal: SizeAnomalySignal,
    ) -> None:
        """Test that RiskScorer evaluates risk only, does not deduplicate, and writes zero Redis keys."""
        # Arrange
        scorer = RiskScorer(alert_threshold=0.4)
        bundle = SignalBundle(
            trade_event=sample_trade,
            fresh_wallet_signal=fresh_wallet_signal,
            size_anomaly_signal=size_anomaly_signal,
        )

        await scorer.assess(bundle)
        # Act
        await scorer.assess(bundle)

        # Assert
        assert await key_count(fake_redis) == 0

    @pytest.mark.asyncio
    async def test_assess_preserves_signals_case_1(
        self,
        sample_trade: TradeEvent,
        fresh_wallet_signal: FreshWalletSignal,
    ) -> None:
        """Test assess preserves original signals in assessment."""
        # Arrange
        scorer = RiskScorer()
        bundle = SignalBundle(
            trade_event=sample_trade,
            fresh_wallet_signal=fresh_wallet_signal,
        )

        # Act
        assessment = await scorer.assess(bundle)

        # Assert
        assert assessment.fresh_wallet_signal == fresh_wallet_signal

    @pytest.mark.asyncio
    async def test_assess_preserves_signals_case_2(
        self,
        sample_trade: TradeEvent,
        fresh_wallet_signal: FreshWalletSignal,
    ) -> None:
        """Test assess preserves original signals in assessment."""
        # Arrange
        scorer = RiskScorer()
        bundle = SignalBundle(
            trade_event=sample_trade,
            fresh_wallet_signal=fresh_wallet_signal,
        )

        # Act
        assessment = await scorer.assess(bundle)

        # Assert
        assert assessment.size_anomaly_signal is None


# ============================================================================
# Batch Analysis Tests
# ============================================================================


class TestBatchAnalysis:
    """Tests for batch assessment."""

    @pytest.mark.asyncio
    async def test_assess_batch_case_1(
        self,
        sample_wallet_profile: WalletProfile,
    ) -> None:
        """Test batch assessment returns assessments for all bundles."""
        # Arrange
        scorer = RiskScorer()

        bundles: list[SignalBundle] = []
        for trade in indexed_trades(3):
            signal = FreshWalletSignal(
                trade_event=trade,
                wallet_profile=sample_wallet_profile,
                confidence=0.8,
                factors={},
            )
            bundles.append(SignalBundle(trade_event=trade, fresh_wallet_signal=signal))

        # Act
        assessments = await scorer.assess_batch(bundles)

        # Assert
        assert len(assessments) == 3

    @pytest.mark.asyncio
    async def test_assess_batch_case_2(
        self,
        sample_wallet_profile: WalletProfile,
    ) -> None:
        """Test batch assessment returns assessments for all bundles."""
        # Arrange
        scorer = RiskScorer()

        bundles: list[SignalBundle] = []
        for trade in indexed_trades(3):
            signal = FreshWalletSignal(
                trade_event=trade,
                wallet_profile=sample_wallet_profile,
                confidence=0.8,
                factors={},
            )
            bundles.append(SignalBundle(trade_event=trade, fresh_wallet_signal=signal))

        # Act
        assessments = await scorer.assess_batch(bundles)

        # Assert
        assert all(isinstance(a, RiskAssessment) for a in assessments)

    @pytest.mark.asyncio
    async def test_assess_batch_empty(self) -> None:
        """Test batch assessment with empty list."""
        # Arrange
        scorer = RiskScorer()

        # Act
        assessments = await scorer.assess_batch([])

        # Assert
        assert assessments == []


# ============================================================================
# Weight Management Tests
# ============================================================================


class TestScoringIdentityAndCompatibility:
    """Every assessment carries its algorithm version and exact configuration, the
    default weights are immutable, and the pre-slice-003 weight-configuration API
    stays functional for one deprecation window (Patrick's 2026-09-11 decision)."""

    def test_default_weights_are_immutable_case_1(self) -> None:
        # Arrange
        # Act
        # Assert
        assert not isinstance(DEFAULT_WEIGHTS, MutableMapping)

    def test_default_weights_are_immutable_case_2(self) -> None:
        # Arrange
        # Act
        # Assert
        assert not hasattr(DEFAULT_WEIGHTS, "__setitem__")

    def test_get_weights_returns_defensive_copy_case_1(self) -> None:
        # Arrange
        scorer = RiskScorer()

        # Act
        weights = scorer.get_weights()

        # Assert
        assert weights == dict(DEFAULT_WEIGHTS)

    def test_get_weights_returns_defensive_copy_case_2(self) -> None:
        # Arrange
        scorer = RiskScorer()

        weights = scorer.get_weights()

        # Mutating the returned copy must not change the scorer's behavior.
        # Act
        weights["fresh_wallet"] = 999
        # Assert
        assert scorer.get_weights() == dict(DEFAULT_WEIGHTS)

    def test_algorithm_version_is_pinned(self) -> None:
        # Arrange
        # Act
        # Assert
        assert SCORING_ALGORITHM_VERSION == "004.1"

    def test_weights_constructor_argument_works_with_deprecation_warning_case_1(self) -> None:
        # Arrange
        custom = {"fresh_wallet": 0.5, "size_anomaly": 0.3, "niche_market": 0.2}

        # Act
        with pytest.warns(DeprecationWarning, match="weights constructor argument"):
            scorer = RiskScorer(weights=custom)

        # Assert
        assert scorer.get_weights() == custom

    def test_weights_constructor_argument_works_with_deprecation_warning_case_2(self) -> None:
        # Arrange
        custom = {"fresh_wallet": 0.5, "size_anomaly": 0.3, "niche_market": 0.2}

        with pytest.warns(DeprecationWarning, match="weights constructor argument"):
            scorer = RiskScorer(weights=custom)

        # The caller's dictionary is copied, not aliased.
        # Act
        custom["fresh_wallet"] = 0.99
        # Assert
        assert scorer.get_weights()["fresh_wallet"] == 0.5

    def test_set_weights_works_with_deprecation_warning_case_1(self) -> None:
        # Arrange
        scorer = RiskScorer()

        # Act
        with pytest.warns(DeprecationWarning, match="set_weights"):
            scorer.set_weights({"fresh_wallet": 0.6, "size_anomaly": 0.25, "niche_market": 0.15})

        # Assert
        assert scorer.get_weights()["fresh_wallet"] == 0.6

    def test_set_weights_works_with_deprecation_warning_case_2(self) -> None:
        # Arrange
        scorer = RiskScorer()

        # Act
        with pytest.warns(DeprecationWarning, match="set_weights"):
            scorer.set_weights({"fresh_wallet": 0.6, "size_anomaly": 0.25, "niche_market": 0.15})

        # Assert
        assert dict(DEFAULT_WEIGHTS)["fresh_wallet"] == 0.40

    @pytest.mark.asyncio
    async def test_assessment_records_version_and_canonical_config_case_1(
        self,
        sample_trade: TradeEvent,
        fresh_wallet_signal: FreshWalletSignal,
    ) -> None:
        # Arrange
        scorer = RiskScorer(alert_threshold=0.8)
        bundle = SignalBundle(trade_event=sample_trade, fresh_wallet_signal=fresh_wallet_signal)

        # Act
        assessment = await scorer.assess(bundle)

        # Assert
        assert assessment.scoring_algorithm_version == SCORING_ALGORITHM_VERSION

    @pytest.mark.asyncio
    async def test_assessment_records_version_and_canonical_config_case_2(
        self,
        sample_trade: TradeEvent,
        fresh_wallet_signal: FreshWalletSignal,
    ) -> None:
        # Arrange
        scorer = RiskScorer(alert_threshold=0.8)
        bundle = SignalBundle(trade_event=sample_trade, fresh_wallet_signal=fresh_wallet_signal)

        # Act
        assessment = await scorer.assess(bundle)

        # Assert
        assert assessment.scoring_config is not None

    @pytest.mark.asyncio
    async def test_assessment_records_version_and_canonical_config_case_3(
        self,
        sample_trade: TradeEvent,
        fresh_wallet_signal: FreshWalletSignal,
    ) -> None:
        # Arrange
        scorer = RiskScorer(alert_threshold=0.8)
        bundle = SignalBundle(trade_event=sample_trade, fresh_wallet_signal=fresh_wallet_signal)

        assessment = await scorer.assess(bundle)

        # Act
        config = json.loads(assessment.scoring_config or "")
        # Assert
        assert config["weights"] == {
            "fresh_wallet": "0.4",
            "size_anomaly": "0.35",
            "niche_market": "0.25",
        }

    @pytest.mark.asyncio
    async def test_assessment_records_version_and_canonical_config_case_4(
        self,
        sample_trade: TradeEvent,
        fresh_wallet_signal: FreshWalletSignal,
    ) -> None:
        # Arrange
        scorer = RiskScorer(alert_threshold=0.8)
        bundle = SignalBundle(trade_event=sample_trade, fresh_wallet_signal=fresh_wallet_signal)

        assessment = await scorer.assess(bundle)

        # Act
        config = json.loads(assessment.scoring_config or "")
        # Assert
        assert config["alert_threshold"] == "0.800"

    @pytest.mark.asyncio
    async def test_assessment_records_version_and_canonical_config_case_5(
        self,
        sample_trade: TradeEvent,
        fresh_wallet_signal: FreshWalletSignal,
    ) -> None:
        # Arrange
        scorer = RiskScorer(alert_threshold=0.8)
        bundle = SignalBundle(trade_event=sample_trade, fresh_wallet_signal=fresh_wallet_signal)

        assessment = await scorer.assess(bundle)

        # Act
        config = json.loads(assessment.scoring_config or "")
        # Assert
        assert config["multi_signal_bonus_2"] == "1.2"

    @pytest.mark.asyncio
    async def test_assessment_records_version_and_canonical_config_case_6(
        self,
        sample_trade: TradeEvent,
        fresh_wallet_signal: FreshWalletSignal,
    ) -> None:
        # Arrange
        scorer = RiskScorer(alert_threshold=0.8)
        bundle = SignalBundle(trade_event=sample_trade, fresh_wallet_signal=fresh_wallet_signal)

        assessment = await scorer.assess(bundle)

        # Act
        config = json.loads(assessment.scoring_config or "")
        # Assert
        assert config["multi_signal_bonus_3"] == "1"  # neutral since the 3+ branch was removed

    @pytest.mark.asyncio
    async def test_assessment_records_version_and_canonical_config_case_7(
        self,
        sample_trade: TradeEvent,
        fresh_wallet_signal: FreshWalletSignal,
    ) -> None:
        # Arrange
        scorer = RiskScorer(alert_threshold=0.8)
        bundle = SignalBundle(trade_event=sample_trade, fresh_wallet_signal=fresh_wallet_signal)

        assessment = await scorer.assess(bundle)

        # Act
        config = json.loads(assessment.scoring_config or "")
        # Assert
        assert config["score_quantum"] == "0.001"

    @pytest.mark.asyncio
    async def test_assessment_records_version_and_canonical_config_case_8(
        self,
        sample_trade: TradeEvent,
        fresh_wallet_signal: FreshWalletSignal,
    ) -> None:
        # Arrange
        scorer = RiskScorer(alert_threshold=0.8)
        bundle = SignalBundle(trade_event=sample_trade, fresh_wallet_signal=fresh_wallet_signal)

        assessment = await scorer.assess(bundle)

        # Act
        config = json.loads(assessment.scoring_config or "")
        # Canonical form: sorted keys, fixed separators, deterministic across calls.
        # Assert
        assert assessment.scoring_config == json.dumps(
            config, sort_keys=True, separators=(",", ":")
        )

    @pytest.mark.asyncio
    async def test_assessment_records_version_and_canonical_config_case_9(
        self,
        sample_trade: TradeEvent,
        fresh_wallet_signal: FreshWalletSignal,
    ) -> None:
        # Arrange
        scorer = RiskScorer(alert_threshold=0.8)
        bundle = SignalBundle(trade_event=sample_trade, fresh_wallet_signal=fresh_wallet_signal)

        assessment = await scorer.assess(bundle)

        # Act
        json.loads(assessment.scoring_config or "")
        # Canonical form: sorted keys, fixed separators, deterministic across calls.
        # Assert
        assert assessment.scoring_config == RiskScorer(alert_threshold=0.8).scoring_config

    @pytest.mark.asyncio
    async def test_custom_weight_assessment_replays_from_its_own_config_case_1(
        self,
        sample_trade: TradeEvent,
        fresh_wallet_signal: FreshWalletSignal,
        size_anomaly_signal: SizeAnomalySignal,
    ) -> None:
        """A row produced under deprecated custom weights replays exactly from the
        weights recorded in its own scoring_config — nothing else is needed."""
        # Arrange
        custom = {"fresh_wallet": 0.7, "size_anomaly": 0.2, "niche_market": 0.1}
        with pytest.warns(DeprecationWarning):
            scorer = RiskScorer(weights=custom)
        bundle = SignalBundle(
            trade_event=sample_trade,
            fresh_wallet_signal=fresh_wallet_signal,
            size_anomaly_signal=size_anomaly_signal,
        )

        # Act
        assessment = await scorer.assess(bundle)

        # Assert
        assert assessment.scoring_config is not None

    @pytest.mark.asyncio
    async def test_custom_weight_assessment_replays_from_its_own_config_case_2(
        self,
        sample_trade: TradeEvent,
        fresh_wallet_signal: FreshWalletSignal,
        size_anomaly_signal: SizeAnomalySignal,
    ) -> None:
        """A row produced under deprecated custom weights replays exactly from the
        weights recorded in its own scoring_config — nothing else is needed."""
        # Arrange
        custom = {"fresh_wallet": 0.7, "size_anomaly": 0.2, "niche_market": 0.1}
        with pytest.warns(DeprecationWarning):
            scorer = RiskScorer(weights=custom)
        bundle = SignalBundle(
            trade_event=sample_trade,
            fresh_wallet_signal=fresh_wallet_signal,
            size_anomaly_signal=size_anomaly_signal,
        )

        assessment = await scorer.assess(bundle)

        stored = json.loads(assessment.scoring_config or "")
        stored_weights = {name: Decimal(value) for name, value in stored["weights"].items()}
        # G1: the stored fresh_wallet weight is recorded but the wallet group adds nothing.
        replayed = (
            quantize_score_value(size_anomaly_signal.confidence) * stored_weights["size_anomaly"]
            + quantize_score_value(size_anomaly_signal.confidence) * stored_weights["niche_market"]
        )
        # Act
        replayed_score = min(replayed, Decimal(1)).quantize(Decimal(stored["score_quantum"]))

        # Assert
        assert Decimal(str(assessment.weighted_score)) == replayed_score

    @pytest.mark.asyncio
    async def test_custom_weight_assessment_replays_from_its_own_config_case_3(
        self,
        sample_trade: TradeEvent,
        fresh_wallet_signal: FreshWalletSignal,
        size_anomaly_signal: SizeAnomalySignal,
    ) -> None:
        """A row produced under deprecated custom weights replays exactly from the
        weights recorded in its own scoring_config — nothing else is needed."""
        # Arrange
        custom = {"fresh_wallet": 0.7, "size_anomaly": 0.2, "niche_market": 0.1}
        with pytest.warns(DeprecationWarning):
            scorer = RiskScorer(weights=custom)
        bundle = SignalBundle(
            trade_event=sample_trade,
            fresh_wallet_signal=fresh_wallet_signal,
            size_anomaly_signal=size_anomaly_signal,
        )

        assessment = await scorer.assess(bundle)

        stored = json.loads(assessment.scoring_config or "")
        stored_weights = {name: Decimal(value) for name, value in stored["weights"].items()}
        # G1: the stored fresh_wallet weight is recorded but the wallet group adds nothing.
        replayed = (
            quantize_score_value(size_anomaly_signal.confidence) * stored_weights["size_anomaly"]
            + quantize_score_value(size_anomaly_signal.confidence) * stored_weights["niche_market"]
        )
        # Act
        replayed_score = min(replayed, Decimal(1)).quantize(Decimal(stored["score_quantum"]))

        # Assert
        assert assessment.should_alert == (replayed_score >= Decimal(stored["alert_threshold"]))

    @pytest.mark.asyncio
    async def test_persisted_record_replays_with_pinned_algorithm_only_case_1(
        self,
        sample_trade: TradeEvent,
        fresh_wallet_signal: FreshWalletSignal,
        size_anomaly_signal: SizeAnomalySignal,
    ) -> None:
        """Recompute a decision from persisted-precision values and pinned weights only.

        This is the durable-record replay contract: everything needed besides the row
        itself is a constant of SCORING_ALGORITHM_VERSION.
        """
        # Arrange
        fresh_conf = 0.7999999999999999
        bundle = SignalBundle(
            trade_event=sample_trade,
            fresh_wallet_signal=replace(fresh_wallet_signal, confidence=fresh_conf),
            size_anomaly_signal=size_anomaly_signal,
        )

        assessment = await RiskScorer(alert_threshold=0.8).assess(bundle)

        # The "persisted row": quantized confidences, score, threshold, and decision.
        stored_size = quantize_score_value(size_anomaly_signal.confidence)
        stored_score = quantize_score_value(assessment.weighted_score)
        quantize_score_value(0.8)

        replayed = stored_size * Decimal(
            str(DEFAULT_WEIGHTS["size_anomaly"])
        ) + stored_size * Decimal(str(DEFAULT_WEIGHTS["niche_market"]))
        # Act
        replayed_score = min(replayed, Decimal(1)).quantize(Decimal("0.001"))

        # Assert
        assert stored_score == replayed_score

    @pytest.mark.asyncio
    async def test_persisted_record_replays_with_pinned_algorithm_only_case_2(
        self,
        sample_trade: TradeEvent,
        fresh_wallet_signal: FreshWalletSignal,
        size_anomaly_signal: SizeAnomalySignal,
    ) -> None:
        """Recompute a decision from persisted-precision values and pinned weights only.

        This is the durable-record replay contract: everything needed besides the row
        itself is a constant of SCORING_ALGORITHM_VERSION.
        """
        # Arrange
        fresh_conf = 0.7999999999999999
        bundle = SignalBundle(
            trade_event=sample_trade,
            fresh_wallet_signal=replace(fresh_wallet_signal, confidence=fresh_conf),
            size_anomaly_signal=size_anomaly_signal,
        )

        assessment = await RiskScorer(alert_threshold=0.8).assess(bundle)

        # The "persisted row": quantized confidences, score, threshold, and decision.
        stored_size = quantize_score_value(size_anomaly_signal.confidence)
        stored_score = quantize_score_value(assessment.weighted_score)
        stored_threshold = quantize_score_value(0.8)

        replayed = stored_size * Decimal(
            str(DEFAULT_WEIGHTS["size_anomaly"])
        ) + stored_size * Decimal(str(DEFAULT_WEIGHTS["niche_market"]))
        # Act
        min(replayed, Decimal(1)).quantize(Decimal("0.001"))

        # Assert
        assert assessment.should_alert == (stored_score >= stored_threshold)


class TestDeprecatedWeightCompatibilityInputs:
    """Round-23 N-R23-4: previously working empty and partial weight mappings.

    The pre-slice-003 API treated an empty constructor mapping as "use the
    defaults" (``weights or DEFAULT_WEIGHTS``) and a signal name missing from
    a partial mapping as a zero contribution (``weights.get(name, 0.0)``).
    The retained compatibility API must preserve those existing inputs, not
    only complete maps, while every new assessment still records the
    effective per-signal weights in its own ``scoring_config``.
    """

    def _single_signal_bundle(
        self, sample_trade: TradeEvent, size_anomaly_signal: SizeAnomalySignal
    ) -> SignalBundle:
        return SignalBundle(trade_event=sample_trade, size_anomaly_signal=size_anomaly_signal)

    def test_empty_constructor_weights_fall_back_to_defaults_case_1(
        self,
        sample_trade: TradeEvent,
        size_anomaly_signal: SizeAnomalySignal,
    ) -> None:
        # Arrange
        with pytest.warns(DeprecationWarning, match="weights constructor argument"):
            scorer = RiskScorer(weights={})

        # Act
        _, count = scorer.calculate_weighted_score(
            self._single_signal_bundle(sample_trade, size_anomaly_signal)
        )

        # Assert
        assert count == 1

    def test_empty_constructor_weights_fall_back_to_defaults_case_2(
        self,
        sample_trade: TradeEvent,
        size_anomaly_signal: SizeAnomalySignal,
    ) -> None:
        # Arrange
        with pytest.warns(DeprecationWarning, match="weights constructor argument"):
            scorer = RiskScorer(weights={})

        # Act
        score, _ = scorer.calculate_weighted_score(
            self._single_signal_bundle(sample_trade, size_anomaly_signal)
        )

        # Assert
        assert is_close(score, 0.42)

    def test_empty_constructor_weights_fall_back_to_defaults_case_3(
        self,
        sample_trade: TradeEvent,
        size_anomaly_signal: SizeAnomalySignal,
    ) -> None:
        # Arrange
        with pytest.warns(DeprecationWarning, match="weights constructor argument"):
            scorer = RiskScorer(weights={})

        # Act
        _, _ = scorer.calculate_weighted_score(
            self._single_signal_bundle(sample_trade, size_anomaly_signal)
        )

        # Assert
        assert scorer.get_weights() == dict(DEFAULT_WEIGHTS)

    def test_partial_constructor_weights_score_missing_signals_as_zero_case_1(
        self,
        sample_trade: TradeEvent,
        size_anomaly_signal: SizeAnomalySignal,
    ) -> None:
        # Arrange
        with pytest.warns(DeprecationWarning, match="weights constructor argument"):
            scorer = RiskScorer(weights={"size_anomaly": 1.0})

        # Act
        _, count = scorer.calculate_weighted_score(
            self._single_signal_bundle(sample_trade, size_anomaly_signal)
        )

        # Assert
        assert count == 1

    def test_partial_constructor_weights_score_missing_signals_as_zero_case_2(
        self,
        sample_trade: TradeEvent,
        size_anomaly_signal: SizeAnomalySignal,
    ) -> None:
        # Arrange
        with pytest.warns(DeprecationWarning, match="weights constructor argument"):
            scorer = RiskScorer(weights={"size_anomaly": 1.0})

        # Act
        score, _ = scorer.calculate_weighted_score(
            self._single_signal_bundle(sample_trade, size_anomaly_signal)
        )

        # Assert
        assert is_close(score, 0.7)

    def test_partial_constructor_weights_score_missing_signals_as_zero_case_3(
        self,
        sample_trade: TradeEvent,
        size_anomaly_signal: SizeAnomalySignal,
    ) -> None:
        # Arrange
        with pytest.warns(DeprecationWarning, match="weights constructor argument"):
            scorer = RiskScorer(weights={"size_anomaly": 1.0})

        # Act
        _, _ = scorer.calculate_weighted_score(
            self._single_signal_bundle(sample_trade, size_anomaly_signal)
        )

        # Assert
        assert scorer.get_weights() == {"size_anomaly": 1.0}

    def test_partial_set_weights_scores_missing_signals_as_zero_case_1(
        self,
        sample_trade: TradeEvent,
        size_anomaly_signal: SizeAnomalySignal,
    ) -> None:
        # Arrange
        scorer = RiskScorer()
        with pytest.warns(DeprecationWarning, match="set_weights"):
            scorer.set_weights({"size_anomaly": 1.0})

        # Act
        _, count = scorer.calculate_weighted_score(
            self._single_signal_bundle(sample_trade, size_anomaly_signal)
        )

        # Assert
        assert count == 1

    def test_partial_set_weights_scores_missing_signals_as_zero_case_2(
        self,
        sample_trade: TradeEvent,
        size_anomaly_signal: SizeAnomalySignal,
    ) -> None:
        # Arrange
        scorer = RiskScorer()
        with pytest.warns(DeprecationWarning, match="set_weights"):
            scorer.set_weights({"size_anomaly": 1.0})

        # Act
        score, _ = scorer.calculate_weighted_score(
            self._single_signal_bundle(sample_trade, size_anomaly_signal)
        )

        # Assert
        assert is_close(score, 0.7)

    def test_partial_weights_record_effective_zero_contributions(
        self,
    ) -> None:
        """A stored row must replay from its own config without knowing the
        missing-key rule, so the implied zeros are recorded explicitly."""
        # Arrange
        with pytest.warns(DeprecationWarning, match="weights constructor argument"):
            scorer = RiskScorer(weights={"size_anomaly": 1.0})

        # Act
        config = json.loads(scorer.scoring_config)

        # Assert
        assert config["weights"] == {
            "fresh_wallet": "0.0",
            "niche_market": "0.0",
            "size_anomaly": "1.0",
        }
