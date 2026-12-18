"""Tests for position size anomaly detection."""

from datetime import UTC, datetime
from decimal import Decimal

import pytest

from polymarket_insider_tracker.detector.models import SizeAnomalySignal
from polymarket_insider_tracker.detector.size_anomaly import (
    DEFAULT_NICHE_VOLUME_THRESHOLD,
    DEFAULT_VOLUME_THRESHOLD,
    SizeAnomalyDetector,
)
from polymarket_insider_tracker.detector.volume_state import (
    NICHE_PRONE_CATEGORIES,
    SizeVolumeEvidence,
    size_volume_evidence,
)
from polymarket_insider_tracker.ingestor.models import MarketMetadata, Token, TradeEvent
from tests.batch_trades import indexed_trades
from tests.closeness import is_close
from tests.fakes.metadata import FakeMetadataSync

# ============================================================================
# Fixtures
# ============================================================================


@pytest.fixture
def fake_metadata_sync() -> FakeMetadataSync:
    """Create a FakeMetadataSync."""
    return FakeMetadataSync()


@pytest.fixture
def sample_token() -> Token:
    """Create a sample token."""
    return Token(
        token_id="token_123",
        outcome="Yes",
        price=Decimal("0.65"),
    )


@pytest.fixture
def sample_metadata(sample_token: Token) -> MarketMetadata:
    """Create sample market metadata."""
    return MarketMetadata(
        condition_id="market_abc123",
        question="Will it rain tomorrow?",
        description="Weather prediction market",
        tokens=(sample_token,),
        category="science",
    )


@pytest.fixture
def sample_trade() -> TradeEvent:
    """Create a sample trade event."""
    return TradeEvent(
        market_id="market_abc123",
        trade_id="tx_001",
        wallet_address="0x1234567890abcdef",
        side="BUY",
        outcome="Yes",
        outcome_index=0,
        price=Decimal("0.65"),
        size=Decimal("10000"),  # $6,500 notional
        timestamp=datetime.now(UTC),
        asset_id="token_123",
        event_title="Weather Market",
    )


# ============================================================================
# SizeAnomalySignal Tests
# ============================================================================


class TestSizeAnomalySignal:
    """Tests for the SizeAnomalySignal dataclass."""

    def test_signal_creation_signal_trade_event_equals_sample_trade_1(
        self, sample_trade: TradeEvent, sample_metadata: MarketMetadata
    ) -> None:
        """Test basic signal creation."""
        signal = SizeAnomalySignal(
            trade_event=sample_trade,
            market_metadata=sample_metadata,
            volume_impact=0.05,
            book_impact=0.10,
            is_niche_market=True,
            confidence=0.75,
            factors={"volume_impact": 0.4, "niche_multiplier": 1.5},
        )

        assert signal.trade_event == sample_trade

    def test_signal_creation_signal_market_metadata_equals_sample_metadata_2(
        self, sample_trade: TradeEvent, sample_metadata: MarketMetadata
    ) -> None:
        """Test basic signal creation."""
        signal = SizeAnomalySignal(
            trade_event=sample_trade,
            market_metadata=sample_metadata,
            volume_impact=0.05,
            book_impact=0.10,
            is_niche_market=True,
            confidence=0.75,
            factors={"volume_impact": 0.4, "niche_multiplier": 1.5},
        )

        assert signal.market_metadata == sample_metadata

    def test_signal_creation_signal_volume_impact_equals_0_05_3(
        self, sample_trade: TradeEvent, sample_metadata: MarketMetadata
    ) -> None:
        """Test basic signal creation."""
        signal = SizeAnomalySignal(
            trade_event=sample_trade,
            market_metadata=sample_metadata,
            volume_impact=0.05,
            book_impact=0.10,
            is_niche_market=True,
            confidence=0.75,
            factors={"volume_impact": 0.4, "niche_multiplier": 1.5},
        )

        assert signal.volume_impact == 0.05

    def test_signal_creation_signal_book_impact_equals_0_1_4(
        self, sample_trade: TradeEvent, sample_metadata: MarketMetadata
    ) -> None:
        """Test basic signal creation."""
        signal = SizeAnomalySignal(
            trade_event=sample_trade,
            market_metadata=sample_metadata,
            volume_impact=0.05,
            book_impact=0.10,
            is_niche_market=True,
            confidence=0.75,
            factors={"volume_impact": 0.4, "niche_multiplier": 1.5},
        )

        assert signal.book_impact == 0.10

    def test_signal_creation_signal_is_niche_market_is_true_5(
        self, sample_trade: TradeEvent, sample_metadata: MarketMetadata
    ) -> None:
        """Test basic signal creation."""
        signal = SizeAnomalySignal(
            trade_event=sample_trade,
            market_metadata=sample_metadata,
            volume_impact=0.05,
            book_impact=0.10,
            is_niche_market=True,
            confidence=0.75,
            factors={"volume_impact": 0.4, "niche_multiplier": 1.5},
        )

        assert signal.is_niche_market is True

    def test_signal_creation_signal_confidence_equals_0_75_6(
        self, sample_trade: TradeEvent, sample_metadata: MarketMetadata
    ) -> None:
        """Test basic signal creation."""
        signal = SizeAnomalySignal(
            trade_event=sample_trade,
            market_metadata=sample_metadata,
            volume_impact=0.05,
            book_impact=0.10,
            is_niche_market=True,
            confidence=0.75,
            factors={"volume_impact": 0.4, "niche_multiplier": 1.5},
        )

        assert signal.confidence == 0.75

    def test_signal_creation_volume_impact_in_signal_factors_7(
        self, sample_trade: TradeEvent, sample_metadata: MarketMetadata
    ) -> None:
        """Test basic signal creation."""
        signal = SizeAnomalySignal(
            trade_event=sample_trade,
            market_metadata=sample_metadata,
            volume_impact=0.05,
            book_impact=0.10,
            is_niche_market=True,
            confidence=0.75,
            factors={"volume_impact": 0.4, "niche_multiplier": 1.5},
        )

        assert "volume_impact" in signal.factors

    def test_wallet_address_property(
        self, sample_trade: TradeEvent, sample_metadata: MarketMetadata
    ) -> None:
        """Test wallet_address property."""
        signal = SizeAnomalySignal(
            trade_event=sample_trade,
            market_metadata=sample_metadata,
            volume_impact=0.05,
            book_impact=0.10,
            is_niche_market=False,
            confidence=0.5,
            factors={},
        )

        assert signal.wallet_address == sample_trade.wallet_address

    def test_market_id_property(
        self, sample_trade: TradeEvent, sample_metadata: MarketMetadata
    ) -> None:
        """Test market_id property."""
        signal = SizeAnomalySignal(
            trade_event=sample_trade,
            market_metadata=sample_metadata,
            volume_impact=0.05,
            book_impact=0.10,
            is_niche_market=False,
            confidence=0.5,
            factors={},
        )

        assert signal.market_id == sample_trade.market_id

    def test_trade_size_usdc_property(
        self, sample_trade: TradeEvent, sample_metadata: MarketMetadata
    ) -> None:
        """Test trade_size_usdc property returns notional value."""
        signal = SizeAnomalySignal(
            trade_event=sample_trade,
            market_metadata=sample_metadata,
            volume_impact=0.05,
            book_impact=0.10,
            is_niche_market=False,
            confidence=0.5,
            factors={},
        )

        # notional = price * size = 0.65 * 10000 = 6500
        assert signal.trade_size_usdc == Decimal("6500.00")

    def test_is_high_confidence_high_signal_is_high_confidence_is_true_1(
        self, sample_trade: TradeEvent, sample_metadata: MarketMetadata
    ) -> None:
        """Test is_high_confidence threshold."""
        high_signal = SizeAnomalySignal(
            trade_event=sample_trade,
            market_metadata=sample_metadata,
            volume_impact=0.05,
            book_impact=0.10,
            is_niche_market=False,
            confidence=0.70,
            factors={},
        )

        assert high_signal.is_high_confidence is True

    def test_is_high_confidence_low_signal_is_high_confidence_is_false_2(
        self, sample_trade: TradeEvent, sample_metadata: MarketMetadata
    ) -> None:
        """Test is_high_confidence threshold."""
        low_signal = SizeAnomalySignal(
            trade_event=sample_trade,
            market_metadata=sample_metadata,
            volume_impact=0.05,
            book_impact=0.10,
            is_niche_market=False,
            confidence=0.69,
            factors={},
        )

        assert low_signal.is_high_confidence is False

    def test_is_very_high_confidence_very_high_is_very_high_confidence_is_true_1(
        self, sample_trade: TradeEvent, sample_metadata: MarketMetadata
    ) -> None:
        """Test is_very_high_confidence threshold."""
        very_high = SizeAnomalySignal(
            trade_event=sample_trade,
            market_metadata=sample_metadata,
            volume_impact=0.05,
            book_impact=0.10,
            is_niche_market=False,
            confidence=0.85,
            factors={},
        )

        assert very_high.is_very_high_confidence is True

    def test_is_very_high_confidence_high_is_very_high_confidence_is_false_2(
        self, sample_trade: TradeEvent, sample_metadata: MarketMetadata
    ) -> None:
        """Test is_very_high_confidence threshold."""
        high = SizeAnomalySignal(
            trade_event=sample_trade,
            market_metadata=sample_metadata,
            volume_impact=0.05,
            book_impact=0.10,
            is_niche_market=False,
            confidence=0.84,
            factors={},
        )

        assert high.is_very_high_confidence is False

    def test_to_dict_has_exactly_the_documented_keys(
        self, sample_trade: TradeEvent, sample_metadata: MarketMetadata
    ) -> None:
        """to_dict emits the documented key set and nothing else."""
        # Arrange
        signal = SizeAnomalySignal(
            trade_event=sample_trade,
            market_metadata=sample_metadata,
            volume_impact=0.05,
            book_impact=0.10,
            is_niche_market=True,
            confidence=0.75,
            factors={"volume_impact": 0.5},
        )

        # Act
        result = signal.to_dict()

        # Assert
        assert set(result) == {
            "wallet_address",
            "market_id",
            "trade_id",
            "trade_size",
            "trade_side",
            "trade_price",
            "market_category",
            "volume_impact",
            "book_impact",
            "volume_impact_measured",
            "book_impact_measured",
            "is_niche_market",
            "confidence",
            "factors",
            "timestamp",
        }

    def test_to_dict_serializes_the_signal_values(
        self, sample_trade: TradeEvent, sample_metadata: MarketMetadata
    ) -> None:
        """to_dict carries the trade, market and signal values, with sizes as strings."""
        # Arrange
        signal = SizeAnomalySignal(
            trade_event=sample_trade,
            market_metadata=sample_metadata,
            volume_impact=0.05,
            book_impact=0.10,
            is_niche_market=True,
            confidence=0.75,
            factors={"volume_impact": 0.5},
        )

        # Act
        result = signal.to_dict()
        values = {key: value for key, value in result.items() if key != "timestamp"}

        # Assert
        assert values == {
            "wallet_address": sample_trade.wallet_address,
            "market_id": sample_trade.market_id,
            "trade_id": sample_trade.trade_id,
            "trade_size": "6500.00",
            "trade_side": "BUY",
            "trade_price": "0.65",
            "market_category": "science",
            "volume_impact": 0.05,
            "book_impact": 0.10,
            "volume_impact_measured": None,
            "book_impact_measured": None,
            "is_niche_market": True,
            "confidence": 0.75,
            "factors": {"volume_impact": 0.5},
        }


# ============================================================================
# SizeAnomalyDetector Initialization Tests
# ============================================================================


@pytest.fixture
def detector(
    fake_metadata_sync: FakeMetadataSync, sample_metadata: MarketMetadata
) -> SizeAnomalyDetector:
    """A default detector whose metadata source serves ``sample_metadata`` for any market."""
    fake_metadata_sync.fallback = sample_metadata
    return SizeAnomalyDetector(fake_metadata_sync)


class TestSizeAnomalyDetectorInit:
    """Tests for SizeAnomalyDetector initialization."""

    def test_default_initialization_detector_volume_threshold_equals_default_volume_threshold_1(
        self, fake_metadata_sync: FakeMetadataSync
    ) -> None:
        """Test detector initializes with default values."""
        detector = SizeAnomalyDetector(fake_metadata_sync)

        assert detector.volume_threshold == DEFAULT_VOLUME_THRESHOLD

    def test_default_initialization_detector_niche_volume_threshold_equals_default_niche_volume_thres_2(
        self, fake_metadata_sync: FakeMetadataSync
    ) -> None:
        """Test detector initializes with default values."""
        detector = SizeAnomalyDetector(fake_metadata_sync)

        assert detector.niche_volume_threshold == DEFAULT_NICHE_VOLUME_THRESHOLD

    def test_custom_thresholds_detector_volume_threshold_equals_0_05_1(
        self, fake_metadata_sync: FakeMetadataSync
    ) -> None:
        """Test detector with custom thresholds."""
        detector = SizeAnomalyDetector(
            fake_metadata_sync,
            volume_threshold=0.05,
            book_threshold=0.10,
            niche_volume_threshold=Decimal("100000"),
        )

        assert detector.volume_threshold == 0.05

    def test_custom_thresholds_detector_niche_volume_threshold_equals_decimal_100000_2(
        self, fake_metadata_sync: FakeMetadataSync
    ) -> None:
        """Test detector with custom thresholds."""
        detector = SizeAnomalyDetector(
            fake_metadata_sync,
            volume_threshold=0.05,
            book_threshold=0.10,
            niche_volume_threshold=Decimal("100000"),
        )

        assert detector.niche_volume_threshold == Decimal("100000")

    @pytest.mark.asyncio
    async def test_book_threshold_is_the_detectors_setting_all_signal_exists_for_signal_in_signals_1(
        self,
        detector: SizeAnomalyDetector,
        fake_metadata_sync: FakeMetadataSync,
        sample_trade: TradeEvent,
    ) -> None:
        strict = SizeAnomalyDetector(fake_metadata_sync, book_threshold=0.10)
        depth = Decimal("100000")  # a $6500 trade is 6.5% of this book; 3.25% of twice it
        signals = [
            await detector.analyze(sample_trade, book_depth=depth),
            await strict.analyze(sample_trade, book_depth=depth),
            await detector.analyze(sample_trade, book_depth=depth * 2),
        ]
        assert all(signal is not None for signal in signals)

    @pytest.mark.asyncio
    async def test_book_threshold_is_the_detectors_setting_book_impact_in_s_factors_for_s_in_signals_if_s_equals_true_false__2(
        self,
        detector: SizeAnomalyDetector,
        fake_metadata_sync: FakeMetadataSync,
        sample_trade: TradeEvent,
    ) -> None:
        strict = SizeAnomalyDetector(fake_metadata_sync, book_threshold=0.10)
        depth = Decimal("100000")  # a $6500 trade is 6.5% of this book; 3.25% of twice it
        signals = [
            await detector.analyze(sample_trade, book_depth=depth),
            await strict.analyze(sample_trade, book_depth=depth),
            await detector.analyze(sample_trade, book_depth=depth * 2),
        ]
        assert ["book_impact" in s.factors for s in signals if s] == [True, False, False]


# ============================================================================
# Volume Impact Tests
# ============================================================================


def _evidence(
    metadata: MarketMetadata, explicit: Decimal | None = None, source: str = "metadata"
) -> SizeVolumeEvidence:
    """The classified volume evidence the detector scores from, at a fixed instant."""
    return size_volume_evidence(
        metadata, source, Decimal("1000"), lambda: datetime(2026, 10, 19, tzinfo=UTC), explicit
    )


class TestVolumeImpactCalculation:
    """The volume impact is the measured ratio of the classified state, never a fabricated 0."""

    def test_volume_impact_calculation(self, sample_metadata: MarketMetadata) -> None:
        # Trade size $1000, daily volume $50000 = 2% impact
        measured = _evidence(sample_metadata, Decimal("50000")).volume_impact_measured
        assert measured == Decimal("0.0200")

    @pytest.mark.parametrize("volume", [None, Decimal("0"), Decimal("-1000")])
    def test_no_usable_volume_has_no_measured_impact(
        self, sample_metadata: MarketMetadata, volume: Decimal | None
    ) -> None:
        evidence = _evidence(sample_metadata, volume)
        assert evidence.volume_impact_measured is None

    @pytest.mark.asyncio
    @pytest.mark.parametrize("volume", [Decimal("0"), Decimal("-1000")])
    async def test_no_usable_volume_signals_zero_impact_signal_exists_1(
        self,
        detector: SizeAnomalyDetector,
        sample_trade: TradeEvent,
        volume: Decimal,
    ) -> None:
        signal = await detector.analyze(
            sample_trade, daily_volume=volume, book_depth=Decimal("32500")
        )

        assert signal is not None

    @pytest.mark.asyncio
    @pytest.mark.parametrize("volume", [Decimal("0"), Decimal("-1000")])
    async def test_no_usable_volume_signals_zero_impact_signal_volume_impact_equals_0_0_2(
        self,
        detector: SizeAnomalyDetector,
        sample_trade: TradeEvent,
        volume: Decimal,
    ) -> None:
        signal = await detector.analyze(
            sample_trade, daily_volume=volume, book_depth=Decimal("32500")
        )

        if signal is None:
            pytest.fail("Expected a size anomaly signal")
        assert signal.volume_impact == 0.0


# ============================================================================
# Book Impact Tests
# ============================================================================


class TestBookImpactCalculation:
    """Tests for order book impact calculation."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("depth", "_expected"),
        [(Decimal("65000"), 0.10), (None, 0.0), (Decimal("0"), 0.0)],
    )
    async def test_book_impact_is_notional_over_depth_or_zero_signal_exists_1(
        self,
        detector: SizeAnomalyDetector,
        sample_trade: TradeEvent,
        depth: Decimal | None,
        _expected: float,
    ) -> None:
        """A $6500 trade over a $65000 book is 10%; no usable depth is 0."""
        signal = await detector.analyze(
            sample_trade, daily_volume=Decimal("65000"), book_depth=depth
        )

        assert signal is not None

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("depth", "expected"),
        [(Decimal("65000"), 0.10), (None, 0.0), (Decimal("0"), 0.0)],
    )
    async def test_book_impact_is_notional_over_depth_or_zero_is_close_signal_book_impact_expected_2(
        self,
        detector: SizeAnomalyDetector,
        sample_trade: TradeEvent,
        depth: Decimal | None,
        expected: float,
    ) -> None:
        """A $6500 trade over a $65000 book is 10%; no usable depth is 0."""
        signal = await detector.analyze(
            sample_trade, daily_volume=Decimal("65000"), book_depth=depth
        )

        if signal is None:
            pytest.fail("Expected a size anomaly signal")
        assert is_close(signal.book_impact, expected)


# ============================================================================
# Niche Market Detection Tests
# ============================================================================


class TestNicheMarketDetection:
    """Niche context follows the volume state and the D3 (d) category rule."""

    def test_niche_market_low_volume(self, sample_metadata: MarketMetadata) -> None:
        # Volume $40k < $50k threshold
        assert _evidence(sample_metadata, Decimal("40000")).niche_basis == "numeric"

    def test_not_niche_high_volume(self, sample_metadata: MarketMetadata) -> None:
        # Volume $100k > $50k threshold
        assert _evidence(sample_metadata, Decimal("100000")).niche_basis == "none"

    def test_niche_threshold_is_the_detectors_setting_detector_niche_volume_threshold_equals_decimal_1000_1(
        self, fake_metadata_sync: FakeMetadataSync
    ) -> None:
        detector = SizeAnomalyDetector(fake_metadata_sync, niche_volume_threshold=Decimal("1000"))
        assert detector.niche_volume_threshold == Decimal("1000")

    def test_niche_threshold_is_the_detectors_setting_evidence_niche_basis_equals_none_2(
        self, fake_metadata_sync: FakeMetadataSync, sample_metadata: MarketMetadata
    ) -> None:
        detector = SizeAnomalyDetector(fake_metadata_sync, niche_volume_threshold=Decimal("1000"))
        evidence = size_volume_evidence(
            sample_metadata,
            "metadata",
            Decimal("1000"),
            lambda: datetime(2026, 10, 19, tzinfo=UTC),
            Decimal("40000"),
            detector.niche_volume_threshold,
        )
        assert evidence.niche_basis == "none"

    @pytest.mark.parametrize(
        ("category", "basis"),
        [(c, "category") for c in sorted(NICHE_PRONE_CATEGORIES)]
        + [(c, "none") for c in ("politics", "sports", "crypto", "entertainment")],
    )
    def test_the_category_decides_niche_only_when_no_volume_was_observed(
        self, sample_token: Token, category: str, basis: str
    ) -> None:
        metadata = MarketMetadata(
            condition_id="test",
            question="Test",
            description="",
            tokens=(sample_token,),
            category=category,
        )
        assert _evidence(metadata).niche_basis == basis

    def test_a_placeholder_category_after_a_failed_lookup_is_not_niche(
        self, sample_token: Token
    ) -> None:
        metadata = MarketMetadata(
            condition_id="test", question="", description="", tokens=(sample_token,)
        )
        assert _evidence(metadata, source="minimal").niche_basis == "none"


# ============================================================================
# Confidence Scoring Tests
# ============================================================================


class TestConfidenceScoring:
    """Tests for confidence score calculation."""

    def test_confidence_volume_impact_only_is_close_confidence_0_5_1(
        self, fake_metadata_sync: FakeMetadataSync
    ) -> None:
        """Test confidence with only volume impact."""
        detector = SizeAnomalyDetector(fake_metadata_sync)

        # Volume impact 3x threshold = max score 0.5
        confidence, _ = detector.calculate_confidence(
            volume_impact=0.06,  # 3x the 0.02 threshold
            book_impact=0.0,
            is_niche=False,
        )

        assert is_close(confidence, 0.5)

    def test_confidence_volume_impact_only_volume_impact_in_factors_2(
        self, fake_metadata_sync: FakeMetadataSync
    ) -> None:
        """Test confidence with only volume impact."""
        detector = SizeAnomalyDetector(fake_metadata_sync)

        # Volume impact 3x threshold = max score 0.5
        _, factors = detector.calculate_confidence(
            volume_impact=0.06,  # 3x the 0.02 threshold
            book_impact=0.0,
            is_niche=False,
        )

        assert "volume_impact" in factors

    def test_confidence_volume_impact_only_is_close_factors_volume_impact_0_5_3(
        self, fake_metadata_sync: FakeMetadataSync
    ) -> None:
        """Test confidence with only volume impact."""
        detector = SizeAnomalyDetector(fake_metadata_sync)

        # Volume impact 3x threshold = max score 0.5
        _, factors = detector.calculate_confidence(
            volume_impact=0.06,  # 3x the 0.02 threshold
            book_impact=0.0,
            is_niche=False,
        )

        assert is_close(factors["volume_impact"], 0.5)

    def test_confidence_book_impact_only_is_close_confidence_0_3_1(
        self, fake_metadata_sync: FakeMetadataSync
    ) -> None:
        """Test confidence with only book impact."""
        detector = SizeAnomalyDetector(fake_metadata_sync)

        # Book impact 3x threshold = max score 0.3
        confidence, _ = detector.calculate_confidence(
            volume_impact=0.0,
            book_impact=0.15,  # 3x the 0.05 threshold
            is_niche=False,
        )

        assert is_close(confidence, 0.3)

    def test_confidence_book_impact_only_book_impact_in_factors_2(
        self, fake_metadata_sync: FakeMetadataSync
    ) -> None:
        """Test confidence with only book impact."""
        detector = SizeAnomalyDetector(fake_metadata_sync)

        # Book impact 3x threshold = max score 0.3
        _, factors = detector.calculate_confidence(
            volume_impact=0.0,
            book_impact=0.15,  # 3x the 0.05 threshold
            is_niche=False,
        )

        assert "book_impact" in factors

    def test_confidence_book_impact_only_is_close_factors_book_impact_0_3_3(
        self, fake_metadata_sync: FakeMetadataSync
    ) -> None:
        """Test confidence with only book impact."""
        detector = SizeAnomalyDetector(fake_metadata_sync)

        # Book impact 3x threshold = max score 0.3
        _, factors = detector.calculate_confidence(
            volume_impact=0.0,
            book_impact=0.15,  # 3x the 0.05 threshold
            is_niche=False,
        )

        assert is_close(factors["book_impact"], 0.3)

    def test_confidence_combined_impacts_is_close_confidence_0_8_1(
        self, fake_metadata_sync: FakeMetadataSync
    ) -> None:
        """Test confidence with both volume and book impact."""
        detector = SizeAnomalyDetector(fake_metadata_sync)

        # Both at 3x threshold = 0.5 + 0.3 = 0.8
        confidence, _ = detector.calculate_confidence(
            volume_impact=0.06,
            book_impact=0.15,
            is_niche=False,
        )

        assert is_close(confidence, 0.8)

    def test_confidence_combined_impacts_volume_impact_in_factors_2(
        self, fake_metadata_sync: FakeMetadataSync
    ) -> None:
        """Test confidence with both volume and book impact."""
        detector = SizeAnomalyDetector(fake_metadata_sync)

        # Both at 3x threshold = 0.5 + 0.3 = 0.8
        _, factors = detector.calculate_confidence(
            volume_impact=0.06,
            book_impact=0.15,
            is_niche=False,
        )

        assert "volume_impact" in factors

    def test_confidence_combined_impacts_book_impact_in_factors_3(
        self, fake_metadata_sync: FakeMetadataSync
    ) -> None:
        """Test confidence with both volume and book impact."""
        detector = SizeAnomalyDetector(fake_metadata_sync)

        # Both at 3x threshold = 0.5 + 0.3 = 0.8
        _, factors = detector.calculate_confidence(
            volume_impact=0.06,
            book_impact=0.15,
            is_niche=False,
        )

        assert "book_impact" in factors

    def test_confidence_niche_multiplier_is_close_confidence_0_5_rel_tol_0_01_abs_tol_0_1(
        self, fake_metadata_sync: FakeMetadataSync
    ) -> None:
        """Test niche multiplier increases confidence."""
        detector = SizeAnomalyDetector(fake_metadata_sync)

        # Volume impact 2x threshold = 0.33, with 1.5x niche = 0.5
        confidence, _ = detector.calculate_confidence(
            volume_impact=0.04,  # 2x threshold
            book_impact=0.0,
            is_niche=True,
        )

        assert is_close(confidence, 0.5, rel_tol=0.01, abs_tol=0)

    def test_confidence_niche_multiplier_niche_multiplier_in_factors_2(
        self, fake_metadata_sync: FakeMetadataSync
    ) -> None:
        """Test niche multiplier increases confidence."""
        detector = SizeAnomalyDetector(fake_metadata_sync)

        # Volume impact 2x threshold = 0.33, with 1.5x niche = 0.5
        _, factors = detector.calculate_confidence(
            volume_impact=0.04,  # 2x threshold
            book_impact=0.0,
            is_niche=True,
        )

        assert "niche_multiplier" in factors

    def test_confidence_niche_multiplier_factors_niche_multiplier_equals_1_5_3(
        self, fake_metadata_sync: FakeMetadataSync
    ) -> None:
        """Test niche multiplier increases confidence."""
        detector = SizeAnomalyDetector(fake_metadata_sync)

        # Volume impact 2x threshold = 0.33, with 1.5x niche = 0.5
        _, factors = detector.calculate_confidence(
            volume_impact=0.04,  # 2x threshold
            book_impact=0.0,
            is_niche=True,
        )

        assert factors["niche_multiplier"] == 1.5

    def test_confidence_niche_only_base_confidence_equals_0_2_1(
        self, fake_metadata_sync: FakeMetadataSync
    ) -> None:
        """Test niche market with no other signals gives base confidence."""
        detector = SizeAnomalyDetector(fake_metadata_sync)

        # No threshold exceeded, but is niche
        confidence, _ = detector.calculate_confidence(
            volume_impact=0.01,  # Below 0.02 threshold
            book_impact=0.01,  # Below 0.05 threshold
            is_niche=True,
        )

        assert confidence == 0.2

    def test_confidence_niche_only_base_niche_base_in_factors_2(
        self, fake_metadata_sync: FakeMetadataSync
    ) -> None:
        """Test niche market with no other signals gives base confidence."""
        detector = SizeAnomalyDetector(fake_metadata_sync)

        # No threshold exceeded, but is niche
        _, factors = detector.calculate_confidence(
            volume_impact=0.01,  # Below 0.02 threshold
            book_impact=0.01,  # Below 0.05 threshold
            is_niche=True,
        )

        assert "niche_base" in factors

    def test_confidence_niche_only_base_factors_niche_base_equals_0_2_3(
        self, fake_metadata_sync: FakeMetadataSync
    ) -> None:
        """Test niche market with no other signals gives base confidence."""
        detector = SizeAnomalyDetector(fake_metadata_sync)

        # No threshold exceeded, but is niche
        _, factors = detector.calculate_confidence(
            volume_impact=0.01,  # Below 0.02 threshold
            book_impact=0.01,  # Below 0.05 threshold
            is_niche=True,
        )

        assert factors["niche_base"] == 0.2

    def test_confidence_clamped_to_max(self, fake_metadata_sync: FakeMetadataSync) -> None:
        """Test confidence is clamped to 1.0."""
        detector = SizeAnomalyDetector(fake_metadata_sync)

        # High impacts with niche multiplier would exceed 1.0
        confidence, _ = detector.calculate_confidence(
            volume_impact=0.10,  # 5x threshold (capped at 3x)
            book_impact=0.20,  # 4x threshold (capped at 3x)
            is_niche=True,  # 1.5x multiplier
        )

        assert confidence == 1.0

    def test_confidence_zero_no_signals_confidence_equals_0_0_1(
        self, fake_metadata_sync: FakeMetadataSync
    ) -> None:
        """Test confidence is zero with no signals."""
        detector = SizeAnomalyDetector(fake_metadata_sync)

        confidence, _ = detector.calculate_confidence(
            volume_impact=0.01,  # Below threshold
            book_impact=0.01,  # Below threshold
            is_niche=False,
        )

        assert confidence == 0.0

    def test_confidence_zero_no_signals_len_factors_equals_0_2(
        self, fake_metadata_sync: FakeMetadataSync
    ) -> None:
        """Test confidence is zero with no signals."""
        detector = SizeAnomalyDetector(fake_metadata_sync)

        _, factors = detector.calculate_confidence(
            volume_impact=0.01,  # Below threshold
            book_impact=0.01,  # Below threshold
            is_niche=False,
        )

        assert len(factors) == 0


# ============================================================================
# Analyze Method Tests
# ============================================================================


class TestAnalyzeMethod:
    """Tests for the analyze method."""

    @pytest.mark.asyncio
    async def test_analyze_high_volume_impact_signal_exists_1(
        self,
        detector: SizeAnomalyDetector,
        sample_trade: TradeEvent,
    ) -> None:
        """Test analyze detects high volume impact trade."""

        # Trade notional = 6500, volume = 65000, impact = 10% > 2% threshold
        signal = await detector.analyze(
            sample_trade,
            daily_volume=Decimal("65000"),
        )

        assert signal is not None

    @pytest.mark.asyncio
    async def test_analyze_high_volume_impact_is_close_signal_volume_impact_0_1_2(
        self,
        detector: SizeAnomalyDetector,
        sample_trade: TradeEvent,
    ) -> None:
        """Test analyze detects high volume impact trade."""

        # Trade notional = 6500, volume = 65000, impact = 10% > 2% threshold
        signal = await detector.analyze(
            sample_trade,
            daily_volume=Decimal("65000"),
        )

        if signal is None:
            pytest.fail("Expected a size anomaly signal")
        assert is_close(signal.volume_impact, 0.10)

    @pytest.mark.asyncio
    async def test_analyze_high_volume_impact_signal_confidence_above_0_1_3(
        self,
        detector: SizeAnomalyDetector,
        sample_trade: TradeEvent,
    ) -> None:
        """Test analyze detects high volume impact trade."""

        # Trade notional = 6500, volume = 65000, impact = 10% > 2% threshold
        signal = await detector.analyze(
            sample_trade,
            daily_volume=Decimal("65000"),
        )

        if signal is None:
            pytest.fail("Expected a size anomaly signal")
        assert signal.confidence > 0.1

    @pytest.mark.asyncio
    async def test_analyze_high_book_impact_signal_exists_1(
        self,
        detector: SizeAnomalyDetector,
        sample_trade: TradeEvent,
    ) -> None:
        """Test analyze detects high book impact trade."""

        # Trade notional = 6500, book depth = 32500, impact = 20% > 5% threshold
        signal = await detector.analyze(
            sample_trade,
            book_depth=Decimal("32500"),
        )

        assert signal is not None

    @pytest.mark.asyncio
    async def test_analyze_high_book_impact_is_close_signal_book_impact_0_2_2(
        self,
        detector: SizeAnomalyDetector,
        sample_trade: TradeEvent,
    ) -> None:
        """Test analyze detects high book impact trade."""

        # Trade notional = 6500, book depth = 32500, impact = 20% > 5% threshold
        signal = await detector.analyze(
            sample_trade,
            book_depth=Decimal("32500"),
        )

        if signal is None:
            pytest.fail("Expected a size anomaly signal")
        assert is_close(signal.book_impact, 0.20)

    @pytest.mark.asyncio
    async def test_analyze_high_book_impact_signal_confidence_above_0_1_3(
        self,
        detector: SizeAnomalyDetector,
        sample_trade: TradeEvent,
    ) -> None:
        """Test analyze detects high book impact trade."""

        # Trade notional = 6500, book depth = 32500, impact = 20% > 5% threshold
        signal = await detector.analyze(
            sample_trade,
            book_depth=Decimal("32500"),
        )

        if signal is None:
            pytest.fail("Expected a size anomaly signal")
        assert signal.confidence > 0.1

    @pytest.mark.asyncio
    async def test_analyze_niche_market_signal_exists_1(
        self,
        detector: SizeAnomalyDetector,
        sample_trade: TradeEvent,
    ) -> None:
        """Test analyze detects niche market trade."""

        # Low volume market (science category with volume unknown)
        signal = await detector.analyze(sample_trade)

        assert signal is not None

    @pytest.mark.asyncio
    async def test_analyze_niche_market_signal_is_niche_market_is_true_2(
        self,
        detector: SizeAnomalyDetector,
        sample_trade: TradeEvent,
    ) -> None:
        """Test analyze detects niche market trade."""

        # Low volume market (science category with volume unknown)
        signal = await detector.analyze(sample_trade)

        if signal is None:
            pytest.fail("Expected a size anomaly signal")
        assert signal.is_niche_market is True

    @pytest.mark.asyncio
    async def test_analyze_niche_market_signal_confidence_equals_0_2_3(
        self,
        detector: SizeAnomalyDetector,
        sample_trade: TradeEvent,
    ) -> None:
        """Test analyze detects niche market trade."""

        # Low volume market (science category with volume unknown)
        signal = await detector.analyze(sample_trade)

        if signal is None:
            pytest.fail("Expected a size anomaly signal")
        assert signal.confidence == 0.2  # niche_base

    @pytest.mark.asyncio
    async def test_analyze_niche_only_below_min_trade_size_skipped(
        self,
        detector: SizeAnomalyDetector,
    ) -> None:
        """Niche-only trades below the min trade size are suppressed."""

        tiny_trade = TradeEvent(
            market_id="market_abc123",
            trade_id="tx_tiny",
            wallet_address="0xabc",
            side="BUY",
            outcome="Yes",
            outcome_index=0,
            price=Decimal("0.5"),
            size=Decimal("100"),  # $50 notional, below default $500 floor
            timestamp=datetime.now(UTC),
            asset_id="token_123",
            event_title="Niche tiny trade",
        )

        signal = await detector.analyze(tiny_trade)
        assert signal is None

    @pytest.mark.asyncio
    async def test_analyze_niche_only_at_min_trade_size_emits_signal_exists_1(
        self,
        detector: SizeAnomalyDetector,
    ) -> None:
        """Niche-only trades at or above the min trade size still emit."""

        ok_trade = TradeEvent(
            market_id="market_abc123",
            trade_id="tx_ok",
            wallet_address="0xabc",
            side="BUY",
            outcome="Yes",
            outcome_index=0,
            price=Decimal("0.5"),
            size=Decimal("2000"),  # $1000 notional, above default $500 floor
            timestamp=datetime.now(UTC),
            asset_id="token_123",
            event_title="Niche ok trade",
        )

        signal = await detector.analyze(ok_trade)
        assert signal is not None

    @pytest.mark.asyncio
    async def test_analyze_niche_only_at_min_trade_size_emits_signal_is_niche_market_is_true_2(
        self,
        detector: SizeAnomalyDetector,
    ) -> None:
        """Niche-only trades at or above the min trade size still emit."""

        ok_trade = TradeEvent(
            market_id="market_abc123",
            trade_id="tx_ok",
            wallet_address="0xabc",
            side="BUY",
            outcome="Yes",
            outcome_index=0,
            price=Decimal("0.5"),
            size=Decimal("2000"),  # $1000 notional, above default $500 floor
            timestamp=datetime.now(UTC),
            asset_id="token_123",
            event_title="Niche ok trade",
        )

        signal = await detector.analyze(ok_trade)
        if signal is None:
            pytest.fail("Expected a size anomaly signal")
        assert signal.is_niche_market is True

    @pytest.mark.asyncio
    async def test_analyze_niche_only_at_min_trade_size_emits_signal_confidence_equals_0_2_3(
        self,
        detector: SizeAnomalyDetector,
    ) -> None:
        """Niche-only trades at or above the min trade size still emit."""

        ok_trade = TradeEvent(
            market_id="market_abc123",
            trade_id="tx_ok",
            wallet_address="0xabc",
            side="BUY",
            outcome="Yes",
            outcome_index=0,
            price=Decimal("0.5"),
            size=Decimal("2000"),  # $1000 notional, above default $500 floor
            timestamp=datetime.now(UTC),
            asset_id="token_123",
            event_title="Niche ok trade",
        )

        signal = await detector.analyze(ok_trade)
        if signal is None:
            pytest.fail("Expected a size anomaly signal")
        assert signal.confidence == 0.2

    @pytest.mark.asyncio
    async def test_niche_min_trade_size_does_not_block_real_anomalies_signal_exists_1(
        self,
        detector: SizeAnomalyDetector,
    ) -> None:
        """A trade that exceeds volume/book thresholds is never blocked by the niche guard."""

        small_but_high_impact_trade = TradeEvent(
            market_id="market_abc123",
            trade_id="tx_small_impact",
            wallet_address="0xabc",
            side="BUY",
            outcome="Yes",
            outcome_index=0,
            price=Decimal("0.5"),
            size=Decimal("200"),  # $100 notional, below niche floor
            timestamp=datetime.now(UTC),
            asset_id="token_123",
            event_title="Small but high-impact",
        )

        # Provide small daily_volume so volume_impact exceeds 2% threshold
        signal = await detector.analyze(small_but_high_impact_trade, daily_volume=Decimal("1000"))
        assert signal is not None

    @pytest.mark.asyncio
    async def test_niche_min_trade_size_does_not_block_real_anomalies_signal_volume_impact_above_0_02_2(
        self,
        detector: SizeAnomalyDetector,
    ) -> None:
        """A trade that exceeds volume/book thresholds is never blocked by the niche guard."""

        small_but_high_impact_trade = TradeEvent(
            market_id="market_abc123",
            trade_id="tx_small_impact",
            wallet_address="0xabc",
            side="BUY",
            outcome="Yes",
            outcome_index=0,
            price=Decimal("0.5"),
            size=Decimal("200"),  # $100 notional, below niche floor
            timestamp=datetime.now(UTC),
            asset_id="token_123",
            event_title="Small but high-impact",
        )

        # Provide small daily_volume so volume_impact exceeds 2% threshold
        signal = await detector.analyze(small_but_high_impact_trade, daily_volume=Decimal("1000"))
        if signal is None:
            pytest.fail("Expected a size anomaly signal")
        assert signal.volume_impact > 0.02

    @pytest.mark.asyncio
    async def test_analyze_no_anomaly(
        self,
        fake_metadata_sync: FakeMetadataSync,
        sample_token: Token,
    ) -> None:
        """Test analyze returns None for normal trade."""
        # Politics category is not niche
        metadata = MarketMetadata(
            condition_id="market_politics",
            question="Will Biden win?",
            description="",
            tokens=(sample_token,),
            category="politics",
        )
        fake_metadata_sync.fallback = metadata

        trade = TradeEvent(
            market_id="market_politics",
            trade_id="tx_normal",
            wallet_address="0xnormal",
            side="BUY",
            outcome="Yes",
            outcome_index=0,
            price=Decimal("0.50"),
            size=Decimal("100"),  # Small trade = $50 notional
            timestamp=datetime.now(UTC),
            asset_id="token_pol",
        )

        detector = SizeAnomalyDetector(fake_metadata_sync)

        # High volume, large book depth = low impact
        signal = await detector.analyze(
            trade,
            daily_volume=Decimal("1000000"),
            book_depth=Decimal("500000"),
        )

        assert signal is None

    @pytest.mark.asyncio
    async def test_analyze_creates_minimal_metadata_on_missing_await_detector_analyze_sample_trade_is_absent_1(
        self,
        fake_metadata_sync: FakeMetadataSync,
        sample_trade: TradeEvent,
    ) -> None:
        """Test analyze creates minimal metadata when market not found."""
        fake_metadata_sync.fallback = None
        detector = SizeAnomalyDetector(fake_metadata_sync)

        # D3 (d): the placeholder category is no niche evidence, so there is no signal...
        assert await detector.analyze(sample_trade) is None

    @pytest.mark.asyncio
    async def test_analyze_creates_minimal_metadata_on_missing_signal_exists_2(
        self,
        fake_metadata_sync: FakeMetadataSync,
        sample_trade: TradeEvent,
    ) -> None:
        """Test analyze creates minimal metadata when market not found."""
        fake_metadata_sync.fallback = None
        detector = SizeAnomalyDetector(fake_metadata_sync)

        # D3 (d): the placeholder category is no niche evidence, so there is no signal...
        await detector.analyze(sample_trade)

        # ...but a caller-asserted volume still works with the minimal metadata.
        signal = await detector.analyze(sample_trade, daily_volume=Decimal("10000"))

        assert signal is not None

    @pytest.mark.asyncio
    async def test_analyze_creates_minimal_metadata_on_missing_signal_market_metadata_condition_id_equals_sample_trade_market_id_3(
        self,
        fake_metadata_sync: FakeMetadataSync,
        sample_trade: TradeEvent,
    ) -> None:
        """Test analyze creates minimal metadata when market not found."""
        fake_metadata_sync.fallback = None
        detector = SizeAnomalyDetector(fake_metadata_sync)

        # D3 (d): the placeholder category is no niche evidence, so there is no signal...
        await detector.analyze(sample_trade)

        # ...but a caller-asserted volume still works with the minimal metadata.
        signal = await detector.analyze(sample_trade, daily_volume=Decimal("10000"))

        if signal is None:
            pytest.fail("Expected a size anomaly signal")
        assert signal.market_metadata.condition_id == sample_trade.market_id

    @pytest.mark.asyncio
    async def test_analyze_creates_minimal_metadata_on_missing_signal_market_metadata_category_equals_other_4(
        self,
        fake_metadata_sync: FakeMetadataSync,
        sample_trade: TradeEvent,
    ) -> None:
        """Test analyze creates minimal metadata when market not found."""
        fake_metadata_sync.fallback = None
        detector = SizeAnomalyDetector(fake_metadata_sync)

        # D3 (d): the placeholder category is no niche evidence, so there is no signal...
        await detector.analyze(sample_trade)

        # ...but a caller-asserted volume still works with the minimal metadata.
        signal = await detector.analyze(sample_trade, daily_volume=Decimal("10000"))

        if signal is None:
            pytest.fail("Expected a size anomaly signal")
        assert signal.market_metadata.category == "other"

    @pytest.mark.asyncio
    async def test_analyze_handles_metadata_exception_await_detector_analyze_sample_trade_is_absent_1(
        self,
        fake_metadata_sync: FakeMetadataSync,
        sample_trade: TradeEvent,
    ) -> None:
        """Test analyze handles exception when fetching metadata."""
        fake_metadata_sync.failures[sample_trade.market_id] = Exception("Redis error")
        detector = SizeAnomalyDetector(fake_metadata_sync)

        # A failed lookup gives no category evidence (D3 (d)); an explicit volume still scores.
        assert await detector.analyze(sample_trade) is None

    @pytest.mark.asyncio
    async def test_analyze_handles_metadata_exception_signal_exists_2(
        self,
        fake_metadata_sync: FakeMetadataSync,
        sample_trade: TradeEvent,
    ) -> None:
        """Test analyze handles exception when fetching metadata."""
        fake_metadata_sync.failures[sample_trade.market_id] = Exception("Redis error")
        detector = SizeAnomalyDetector(fake_metadata_sync)

        # A failed lookup gives no category evidence (D3 (d)); an explicit volume still scores.
        await detector.analyze(sample_trade)
        signal = await detector.analyze(sample_trade, daily_volume=Decimal("10000"))

        assert signal is not None

    @pytest.mark.asyncio
    async def test_analyze_handles_metadata_exception_signal_market_metadata_category_equals_other_3(
        self,
        fake_metadata_sync: FakeMetadataSync,
        sample_trade: TradeEvent,
    ) -> None:
        """Test analyze handles exception when fetching metadata."""
        fake_metadata_sync.failures[sample_trade.market_id] = Exception("Redis error")
        detector = SizeAnomalyDetector(fake_metadata_sync)

        # A failed lookup gives no category evidence (D3 (d)); an explicit volume still scores.
        await detector.analyze(sample_trade)
        signal = await detector.analyze(sample_trade, daily_volume=Decimal("10000"))

        if signal is None:
            pytest.fail("Expected a size anomaly signal")
        assert signal.market_metadata.category == "other"

    @pytest.mark.asyncio
    async def test_analyze_low_confidence_filtered(
        self,
        fake_metadata_sync: FakeMetadataSync,
        sample_token: Token,
    ) -> None:
        """Test analyze returns None when confidence is below 0.1."""
        # Use a mainstream category with below-threshold impacts
        metadata = MarketMetadata(
            condition_id="market_sports",
            question="Super Bowl winner?",
            description="",
            tokens=(sample_token,),
            category="sports",
        )
        fake_metadata_sync.fallback = metadata

        trade = TradeEvent(
            market_id="market_sports",
            trade_id="tx_small",
            wallet_address="0xsmall",
            side="BUY",
            outcome="Yes",
            outcome_index=0,
            price=Decimal("0.50"),
            size=Decimal("10"),  # Tiny trade
            timestamp=datetime.now(UTC),
            asset_id="token_sports",
        )

        detector = SizeAnomalyDetector(fake_metadata_sync)

        # High volume but below threshold impacts
        signal = await detector.analyze(
            trade,
            daily_volume=Decimal("10000000"),  # $10M volume
            book_depth=Decimal("1000000"),  # $1M depth
        )

        assert signal is None


# ============================================================================
# Batch Analysis Tests
# ============================================================================


class TestBatchAnalysis:
    """Tests for batch analysis."""

    @pytest.mark.asyncio
    async def test_analyze_batch_returns_signals(self, detector: SizeAnomalyDetector) -> None:
        """Test batch analysis returns signals for anomalous trades."""
        trades = [
            TradeEvent(
                market_id="market_abc123",
                trade_id=f"tx_{i}",
                wallet_address=f"0xwallet{i}",
                side="BUY",
                outcome="Yes",
                outcome_index=0,
                price=Decimal("0.50"),
                size=Decimal("10000"),  # Large trade
                timestamp=datetime.now(UTC),
                asset_id="token_123",
            )
            for i in range(3)
        ]

        signals = await detector.analyze_batch(trades)

        # All trades are in niche category with unknown volume
        assert len(signals) == 3

    @pytest.mark.asyncio
    async def test_analyze_batch_with_volume_data_len_signals_equals_1_1(
        self, detector: SizeAnomalyDetector
    ) -> None:
        """Test batch analysis uses provided volume data."""
        trades = [
            TradeEvent(
                market_id="market_abc123",
                trade_id="tx_1",
                wallet_address="0xwallet1",
                side="BUY",
                outcome="Yes",
                outcome_index=0,
                price=Decimal("0.50"),
                size=Decimal("10000"),  # $5000 notional
                timestamp=datetime.now(UTC),
                asset_id="token_123",
            )
        ]

        # $5000 trade / $50000 volume = 10% impact
        signals = await detector.analyze_batch(
            trades,
            volume_data={"market_abc123": Decimal("50000")},
        )

        assert len(signals) == 1

    @pytest.mark.asyncio
    async def test_analyze_batch_with_volume_data_is_close_signals_0_volume_impact_0_1_2(
        self, detector: SizeAnomalyDetector
    ) -> None:
        """Test batch analysis uses provided volume data."""
        trades = [
            TradeEvent(
                market_id="market_abc123",
                trade_id="tx_1",
                wallet_address="0xwallet1",
                side="BUY",
                outcome="Yes",
                outcome_index=0,
                price=Decimal("0.50"),
                size=Decimal("10000"),  # $5000 notional
                timestamp=datetime.now(UTC),
                asset_id="token_123",
            )
        ]

        # $5000 trade / $50000 volume = 10% impact
        signals = await detector.analyze_batch(
            trades,
            volume_data={"market_abc123": Decimal("50000")},
        )

        assert is_close(signals[0].volume_impact, 0.10)

    @pytest.mark.asyncio
    async def test_analyze_batch_handles_errors_await_detector_analyze_batch_trades_equals_1(
        self,
        fake_metadata_sync: FakeMetadataSync,
    ) -> None:
        """Test batch analysis handles individual trade errors."""
        # The first market's lookup fails; the second market is unknown.
        fake_metadata_sync.failures["market_0"] = Exception("Error")
        fake_metadata_sync.fallback = None

        trades = indexed_trades(2)

        detector = SizeAnomalyDetector(fake_metadata_sync)
        assert await detector.analyze_batch(trades) == []  # no category evidence (D3 (d))

        # Both still produce signals from the asserted volume (minimal metadata fallback)

    @pytest.mark.asyncio
    async def test_analyze_batch_handles_errors_len_signals_equals_2_2(
        self,
        fake_metadata_sync: FakeMetadataSync,
    ) -> None:
        """Test batch analysis handles individual trade errors."""
        # The first market's lookup fails; the second market is unknown.
        fake_metadata_sync.failures["market_0"] = Exception("Error")
        fake_metadata_sync.fallback = None

        trades = indexed_trades(2)

        detector = SizeAnomalyDetector(fake_metadata_sync)
        await detector.analyze_batch(trades)
        volumes = {t.market_id: Decimal("10000") for t in trades}
        signals = await detector.analyze_batch(trades, volume_data=volumes)

        # Both still produce signals from the asserted volume (minimal metadata fallback)
        assert len(signals) == 2

    @pytest.mark.asyncio
    async def test_analyze_batch_empty_list(self, fake_metadata_sync: FakeMetadataSync) -> None:
        """Test batch analysis with empty list."""
        detector = SizeAnomalyDetector(fake_metadata_sync)
        signals = await detector.analyze_batch([])

        assert signals == []
