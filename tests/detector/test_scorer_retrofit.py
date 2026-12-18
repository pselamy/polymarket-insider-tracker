"""Boundary and observability checks for the scoring adapter."""

import logging
import warnings
from dataclasses import replace
from decimal import ROUND_DOWN, Context, Decimal, localcontext

import pytest
from hypothesis import given
from hypothesis import strategies as st

from polymarket_insider_tracker.detector.models import SizeAnomalySignal
from polymarket_insider_tracker.detector.scorer import (
    RiskScorer,
    SignalBundle,
    quantize_score_value,
    size_group_score,
)
from polymarket_insider_tracker.ingestor.models import MarketMetadata, Token, TradeEvent


@pytest.fixture
def sample_metadata() -> MarketMetadata:
    return MarketMetadata(
        condition_id="market_abc123",
        question="Q?",
        description="",
        tokens=(Token(token_id="token_123", outcome="Yes", price=Decimal("0.65")),),
        category="science",
    )


def test_confidence_rounding_ignores_ambient_decimal_mode() -> None:
    # Arrange
    with localcontext(Context(rounding=ROUND_DOWN)):
        # Act
        result = quantize_score_value(0.0016)
    # Assert
    assert result == Decimal("0.002")


def test_score_rounding_ignores_ambient_decimal_mode() -> None:
    # Arrange
    with localcontext(Context(rounding=ROUND_DOWN)):
        # Act
        result = size_group_score({"size_anomaly": 0.6}, 0.001, niche=False)
    # Assert
    assert result == (0.001, 1)


@given(st.integers(min_value=0, max_value=1000))
def test_missing_size_weight_contributes_zero(confidence: int) -> None:
    # Arrange
    weights = {"niche_market": 0.25}
    # Act
    result = size_group_score(weights, confidence / 1000, niche=False)
    # Assert
    assert result == (0.0, 1)


def test_score_is_capped_for_custom_weights() -> None:
    # Arrange
    weights = {"size_anomaly": 2.0}
    # Act
    result = size_group_score(weights, 0.9, niche=False)
    # Assert
    assert result == (1.0, 1)


def test_constructor_warning_describes_compatibility() -> None:
    # Arrange
    with warnings.catch_warnings(record=True) as captured:
        warnings.simplefilter("always")
        # Act
        RiskScorer(weights={})
    # Assert
    assert str(captured[0].message) == (
        "the RiskScorer weights constructor argument is deprecated and will be removed "
        "after the slice-003 compatibility window; custom weights are recorded per assessment in"
        " scoring_config so stored records remain replayable"
    )


def test_set_weights_warning_describes_compatibility() -> None:
    # Arrange
    scorer = RiskScorer()
    with warnings.catch_warnings(record=True) as captured:
        warnings.simplefilter("always")
        # Act
        scorer.set_weights({"size_anomaly": 0.2})
    # Assert
    assert str(captured[0].message) == (
        "RiskScorer.set_weights is deprecated and will be removed after the slice-003"
        " compatibility window; custom weights are recorded per assessment in"
        " scoring_config so stored records remain replayable"
    )


def test_constructor_logs_configuration(caplog: pytest.LogCaptureFixture) -> None:
    # Arrange
    caplog.set_level(logging.INFO, logger="polymarket_insider_tracker.detector.scorer")
    # Act
    scorer = RiskScorer(alert_threshold=0.123)
    # Assert
    assert caplog.messages == [
        f"RiskScorer algorithm=004.1 threshold=0.123 config={scorer.scoring_config}"
    ]


def test_set_weights_logs_new_weights(caplog: pytest.LogCaptureFixture) -> None:
    # Arrange
    scorer = RiskScorer()
    caplog.set_level(logging.INFO, logger="polymarket_insider_tracker.detector.scorer")
    # Act
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", DeprecationWarning)
        scorer.set_weights({"size_anomaly": 0.2})
    # Assert
    assert caplog.messages == ["Updated risk scorer weights: {'size_anomaly': 0.2}"]


async def test_alert_logs_truncated_identifiers(
    caplog: pytest.LogCaptureFixture,
    sample_trade: TradeEvent,
    size_anomaly_signal: SizeAnomalySignal,
) -> None:
    # Arrange
    scorer = RiskScorer(alert_threshold=0.4)
    bundle = SignalBundle(trade_event=sample_trade, size_anomaly_signal=size_anomaly_signal)
    caplog.set_level(logging.INFO, logger="polymarket_insider_tracker.detector.scorer")
    # Act
    await scorer.assess(bundle)
    # Assert
    assert caplog.messages == [
        f"Risk assessment triggered alert: wallet={sample_trade.wallet_address[:10]}..., "
        f"market={sample_trade.market_id[:10]}..., score=0.42, signals=1"
    ]


@pytest.mark.parametrize("field", ["wallet_address", "market_id", "size_anomaly_signal"])
async def test_assessment_retains_bundle_fields(
    field: str, sample_trade: TradeEvent, size_anomaly_signal: SizeAnomalySignal
) -> None:
    # Arrange
    bundle = SignalBundle(sample_trade, size_anomaly_signal=size_anomaly_signal)
    # Act
    assessment = await RiskScorer().assess(bundle)
    # Assert
    assert getattr(assessment, field) == getattr(bundle, field)


async def test_assessment_preserves_trade_evidence(sample_trade: TradeEvent) -> None:
    # Arrange
    from datetime import UTC, datetime

    from polymarket_insider_tracker.detector.detector_config import default_detector_config
    from polymarket_insider_tracker.detector.evaluation import TradeEvidence

    evidence = TradeEvidence(datetime(2026, 1, 1, tzinfo=UTC), default_detector_config())
    bundle = SignalBundle(sample_trade, evidence=evidence)
    # Act
    assessment = await RiskScorer().assess(bundle)
    # Assert
    assert assessment.evidence is evidence


def test_updated_weights_refresh_recorded_config() -> None:
    # Arrange
    scorer = RiskScorer()
    # Act
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", DeprecationWarning)
        scorer.set_weights({"size_anomaly": 0.2})
    # Assert
    assert '"size_anomaly":"0.2"' in scorer.scoring_config


def test_deprecation_warning_requests_caller_stacklevel(monkeypatch: pytest.MonkeyPatch) -> None:
    # Arrange
    levels: list[int] = []

    def record_warning(_message: str, _category: type[Warning], *, stacklevel: int = 1) -> None:
        levels.append(stacklevel)

    monkeypatch.setattr(warnings, "warn", record_warning)
    # Act
    RiskScorer(weights={})
    # Assert
    assert levels == [3]


@pytest.mark.parametrize(
    ("field", "expected"),
    [
        ("volume_available", True),
        ("market_daily_volume", Decimal("10000")),
        ("book_depth_available", False),
    ],
)
async def test_size_diagnostics_from_available_volume(
    sample_trade: TradeEvent, size_anomaly_signal: SizeAnomalySignal, field: str, expected: object
) -> None:
    # Arrange
    from polymarket_insider_tracker.detector.volume_state import (
        SizeVolumeEvidence,
        VolumeState,
        VolumeVerdict,
    )

    verdict = VolumeVerdict(
        VolumeState.AVAILABLE, "available", Decimal("10000"), True, "10000", "gamma", None, "30"
    )
    evidence = SizeVolumeEvidence(verdict, Decimal("0.325"), "numeric", "science", "metadata")
    signal = replace(size_anomaly_signal, volume_evidence=evidence)
    # Act
    assessment = await RiskScorer().assess(SignalBundle(sample_trade, size_anomaly_signal=signal))
    # Assert
    assert getattr(assessment, field) == expected


async def test_size_diagnostics_without_volume_evidence(
    sample_trade: TradeEvent, size_anomaly_signal: SizeAnomalySignal
) -> None:
    # Arrange
    bundle = SignalBundle(sample_trade, size_anomaly_signal=size_anomaly_signal)
    # Act
    assessment = await RiskScorer().assess(bundle)
    # Assert
    assert assessment.book_depth_available is False


async def test_fresh_age_diagnostic(sample_trade: TradeEvent, fresh_wallet_signal: object) -> None:
    # Arrange
    from polymarket_insider_tracker.detector.models import FreshWalletSignal

    if not isinstance(fresh_wallet_signal, FreshWalletSignal):
        raise TypeError("expected fresh wallet signal")
    bundle = SignalBundle(sample_trade, fresh_wallet_signal=fresh_wallet_signal)
    # Act
    assessment = await RiskScorer().assess(bundle)
    # Assert
    assert assessment.wallet_age_known is (fresh_wallet_signal.wallet_profile.age_hours is not None)
