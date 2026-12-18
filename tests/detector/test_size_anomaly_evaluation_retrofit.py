"""Evaluation snapshots preserve the instant, notional, and volume classification."""

import logging
from datetime import UTC, datetime
from decimal import Decimal

import pytest
from hypothesis import given
from hypothesis import strategies as st

from polymarket_insider_tracker.detector.size_anomaly import SizeAnomalyDetector
from polymarket_insider_tracker.ingestor.models import TradeEvent
from tests.detector.test_batch_characterization import make_trade
from tests.fakes.metadata import FakeMetadataSync


class FloorDetector(SizeAnomalyDetector):
    """Use exactly the signal-emission confidence floor."""

    def calculate_confidence(
        self, *, volume_impact: float, book_impact: float, is_niche: bool
    ) -> tuple[float, dict[str, float]]:
        return 0.1, {"volume": volume_impact, "book": book_impact, "niche": float(is_niche)}


class InspectableDetector(SizeAnomalyDetector):
    """Expose the detector's boundary decisions to focused contract tests."""

    def should_skip(self, trade: TradeEvent, volume: float, book: float, niche: bool) -> bool:
        return self._should_skip_trade(trade, volume, book, niche)

    def book_impact(self, notional: Decimal, depth: Decimal) -> float:
        return self._calculate_book_impact(notional, depth)


async def test_evaluation_records_the_requested_instant() -> None:
    # Arrange
    detector = SizeAnomalyDetector(FakeMetadataSync())
    instant = datetime(2026, 10, 21, tzinfo=UTC)

    # Act
    evaluation = await detector.evaluate(make_trade("t"), evaluated_at=instant)

    # Assert
    assert evaluation.evaluated_at == instant


async def test_evaluation_records_the_trade_notional() -> None:
    # Arrange
    detector = SizeAnomalyDetector(FakeMetadataSync())
    trade = make_trade("t", size="10000")

    # Act
    evaluation = await detector.evaluate(trade, evaluated_at=datetime(2026, 10, 21, tzinfo=UTC))

    # Assert
    assert evaluation.notional == Decimal("5000")


async def test_evaluation_records_the_measured_volume_impact() -> None:
    # Arrange
    detector = SizeAnomalyDetector(FakeMetadataSync())
    trade = make_trade("t", size="10000")

    # Act
    evaluation = await detector.evaluate(
        trade, evaluated_at=datetime(2026, 10, 21, tzinfo=UTC), daily_volume=Decimal("100000")
    )

    # Assert
    assert evaluation.volume.volume_impact_measured == Decimal("0.05")


async def test_signal_retains_the_volume_evidence_from_its_evaluation() -> None:
    # Arrange
    detector = SizeAnomalyDetector(FakeMetadataSync())
    trade = make_trade("t", size="10000")

    # Act
    evaluation = await detector.evaluate(
        trade, evaluated_at=datetime(2026, 10, 21, tzinfo=UTC), daily_volume=Decimal("100000")
    )

    # Assert
    assert (evaluation.signal.volume_evidence if evaluation.signal else None) == evaluation.volume


async def test_confidence_at_the_emission_floor_is_retained() -> None:
    # Arrange
    detector = FloorDetector(FakeMetadataSync())
    trade = make_trade("t")

    # Act
    signal = await detector.analyze(trade, daily_volume=Decimal("100000"))

    # Assert
    assert signal is not None


async def test_evaluation_uses_the_configured_niche_volume_threshold() -> None:
    # Arrange
    detector = SizeAnomalyDetector(FakeMetadataSync(), niche_volume_threshold=Decimal("100000"))
    trade = make_trade("t")

    # Act
    evaluation = await detector.evaluate(
        trade, evaluated_at=datetime(2026, 10, 21, tzinfo=UTC), daily_volume=Decimal("75000")
    )

    # Assert
    assert evaluation.volume.niche_basis == "numeric"


@pytest.mark.parametrize(
    ("volume", "book", "niche", "size", "skip"),
    [
        (0.02, 0.05, False, "1000", True),
        (0.0201, 0.0, False, "1000", False),
        (0.0, 0.0501, False, "1000", False),
        (0.0, 0.0, True, "998", True),
        (0.0, 0.0, True, "1000", False),
        (0.0201, 0.0, True, "998", False),
        (0.0, 0.0501, True, "998", False),
    ],
)
def test_skip_trade_at_thresholds(
    volume: float, book: float, niche: bool, size: str, skip: bool
) -> None:
    # Arrange
    detector = InspectableDetector(FakeMetadataSync())
    trade = make_trade("t", size=size)

    # Act
    actual = detector.should_skip(trade, volume, book, niche)

    # Assert
    assert actual is skip


@given(depth=st.decimals(min_value="0.01", max_value="1000000", places=2))
def test_book_impact_is_notional_divided_by_positive_depth(depth: Decimal) -> None:
    # Arrange
    detector = InspectableDetector(FakeMetadataSync())
    notional = Decimal("5000")

    # Act
    impact = detector.book_impact(notional, depth)

    # Assert
    assert impact == float(notional / depth)


@pytest.mark.parametrize(("volume", "book"), [(0.02, 0.0), (0.0, 0.05)])
def test_confidence_does_not_score_an_impact_equal_to_its_threshold(
    volume: float, book: float
) -> None:
    # Arrange
    detector = SizeAnomalyDetector(FakeMetadataSync())

    # Act
    result = detector.calculate_confidence(volume_impact=volume, book_impact=book, is_niche=False)

    # Assert
    assert result == (0.0, {})


def test_book_confidence_saturates_at_three_times_threshold() -> None:
    # Arrange
    detector = SizeAnomalyDetector(FakeMetadataSync())

    # Act
    confidence, _ = detector.calculate_confidence(
        volume_impact=0.0, book_impact=0.2, is_niche=False
    )

    # Assert
    assert confidence == 0.3


async def test_batch_uses_book_depth_for_each_market() -> None:
    # Arrange
    detector = SizeAnomalyDetector(FakeMetadataSync())
    trade = make_trade("t")

    # Act
    signals = await detector.analyze_batch([trade], book_data={trade.market_id: Decimal("50000")})

    # Assert
    assert [signal.book_impact for signal in signals] == [0.1]


@pytest.mark.parametrize(
    ("niche", "size", "expected"),
    [
        (True, "998", "Trade t niche-only but size 499.0 < min 500, skipping"),
        (False, "1000", "Trade t does not exceed thresholds: volume=0.0100, book=0.0200"),
    ],
)
def test_skip_trade_logs_the_reason(
    caplog: pytest.LogCaptureFixture, niche: bool, size: str, expected: str
) -> None:
    # Arrange
    detector = InspectableDetector(FakeMetadataSync())
    trade = make_trade("t", size=size)

    # Act
    with caplog.at_level(logging.DEBUG, logger=SizeAnomalyDetector.__module__):
        detector.should_skip(trade, 0.01, 0.02, niche)

    # Assert
    assert [record.getMessage() for record in caplog.records] == [expected]


async def test_emitted_signal_log_describes_the_trade(caplog: pytest.LogCaptureFixture) -> None:
    # Arrange
    detector = SizeAnomalyDetector(FakeMetadataSync())
    trade = make_trade("t", market="longmarketidentifier")

    # Act
    with caplog.at_level(logging.INFO, logger=SizeAnomalyDetector.__module__):
        await detector.analyze(trade, daily_volume=Decimal("100000"), book_depth=Decimal("50000"))

    # Assert
    assert [
        record.getMessage()
        for record in caplog.records
        if record.name == SizeAnomalyDetector.__module__
    ] == [
        "Size anomaly signal: market=longmarket..., size=5000.0, volume_impact=0.0500, "
        "book_impact=0.1000, niche=False, confidence=0.62"
    ]
