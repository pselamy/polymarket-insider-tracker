"""Additional fresh-wallet boundary and evaluation invariants."""

import asyncio
import logging
import warnings
from dataclasses import replace
from datetime import UTC, datetime
from decimal import Decimal
from typing import cast

import pytest
from hypothesis import given
from hypothesis import strategies as st

from polymarket_insider_tracker.detector.evaluation import WalletClassification
from polymarket_insider_tracker.detector.fresh_wallet import FreshWalletDetector
from tests.detector.test_fresh_wallet import (
    FakeWalletAnalyzer,
    create_trade_event,
    create_wallet_profile,
)


@given(boundary=st.integers(min_value=1, max_value=1000), nonce=st.integers(0, 1001))
def test_freshness_uses_exclusive_transaction_boundary(boundary: int, nonce: int) -> None:
    # Arrange
    analyzer = FakeWalletAnalyzer()
    detector = FreshWalletDetector(analyzer, fresh_transaction_boundary=boundary)
    analyzer.register(create_wallet_profile(nonce=nonce, age_hours=24.0))
    trade = create_trade_event()

    # Act
    signal = asyncio.run(detector.analyze(trade))

    # Assert
    assert (signal is not None) == (nonce < boundary)


@pytest.mark.parametrize("value", [1.5, "5", True])
def test_noninteger_boundary_is_rejected(value: object) -> None:
    # Arrange
    analyzer = FakeWalletAnalyzer()

    # Act / Assert
    with pytest.raises(ValueError, match="integer, not boolean"):
        FreshWalletDetector(analyzer, fresh_transaction_boundary=cast(int, value))


@pytest.mark.parametrize(
    ("nonce", "age", "expected"),
    [
        (2, 24.0, WalletClassification.FRESH),
        (2, None, WalletClassification.LOW_ACTIVITY_UNKNOWN_AGE),
        (5, 24.0, WalletClassification.KNOWN_NONQUALIFYING),
    ],
)
async def test_evaluation_preserves_timestamp_and_classification(
    nonce: int, age: float | None, expected: WalletClassification
) -> None:
    # Arrange
    analyzer = FakeWalletAnalyzer()
    analyzer.register(create_wallet_profile(nonce=nonce, age_hours=age))
    detector = FreshWalletDetector(analyzer)
    instant = datetime(2026, 1, 2, tzinfo=UTC)
    trade = create_trade_event(size=Decimal("3000"))

    # Act
    result = await detector.evaluate(trade, evaluated_at=instant)

    # Assert
    assert (result.evaluated_at, result.classification, result.boundary) == (instant, expected, 5)


@pytest.mark.parametrize("boundary", [1, 2**53 - 1])
def test_boundary_accepts_both_limits(boundary: int) -> None:
    # Arrange
    analyzer = FakeWalletAnalyzer()

    # Act
    detector = FreshWalletDetector(analyzer, fresh_transaction_boundary=boundary)

    # Assert
    assert detector.fresh_transaction_boundary == boundary


@pytest.mark.parametrize("nonce", [0, 2**53 - 2])
def test_legacy_nonce_accepts_both_limits(nonce: int) -> None:
    # Arrange
    analyzer = FakeWalletAnalyzer()

    # Act
    with pytest.deprecated_call():
        detector = FreshWalletDetector(analyzer, max_nonce=nonce)

    # Assert
    assert detector.fresh_transaction_boundary == nonce + 1


@pytest.mark.parametrize(
    ("kwargs", "message"),
    [
        ({"max_nonce": True}, "max_nonce must be an integer, not boolean"),
        ({"max_nonce": -1}, "max_nonce must be a non-negative integer"),
        (
            {"fresh_transaction_boundary": True},
            "fresh_transaction_boundary must be an integer, not boolean",
        ),
        (
            {"max_nonce": 5, "fresh_transaction_boundary": 5},
            "Conflicting parameters: fresh_transaction_boundary=5 does not match max_nonce=5 (expected 6)",
        ),
    ],
)
def test_constructor_errors_have_exact_message(kwargs: dict[str, int], message: str) -> None:
    # Arrange
    analyzer = FakeWalletAnalyzer()

    # Act
    with pytest.raises(ValueError) as error:
        FreshWalletDetector(
            analyzer,
            max_nonce=kwargs.get("max_nonce"),
            fresh_transaction_boundary=kwargs.get("fresh_transaction_boundary"),
        )

    # Assert
    assert str(error.value) == message


@pytest.mark.parametrize(
    ("size", "nonce", "expected"),
    [
        ("100", 2, "Trade trade123 below minimum size: 50.0 < 1000"),
        (
            "3000",
            5,
            "Wallet 0x1234567890123456789012345678901234567890 is not fresh (nonce=5, age=24.0)",
        ),
        (
            "3000",
            2,
            "Fresh wallet signal: wallet=0x12345678..., market=market123..., size=1500.0, confidence=0.50",
        ),
    ],
)
async def test_evaluation_logs_its_decision(
    size: str, nonce: int, expected: str, caplog: pytest.LogCaptureFixture
) -> None:
    # Arrange
    analyzer = FakeWalletAnalyzer()
    analyzer.register(create_wallet_profile(nonce=nonce))
    detector = FreshWalletDetector(analyzer)
    trade = create_trade_event(size=Decimal(size))

    # Act
    with caplog.at_level(logging.DEBUG, logger="polymarket_insider_tracker.detector.fresh_wallet"):
        await detector.evaluate(trade, evaluated_at=datetime(2026, 1, 2, tzinfo=UTC))

    # Assert
    assert caplog.messages == [expected]


async def test_small_trade_evaluation_preserves_timestamp_and_classification() -> None:
    # Arrange
    detector = FreshWalletDetector(FakeWalletAnalyzer())
    instant = datetime(2026, 1, 2, tzinfo=UTC)
    trade = create_trade_event(size=Decimal("100"))

    # Act
    result = await detector.evaluate(trade, evaluated_at=instant)

    # Assert
    assert (result.evaluated_at, result.classification) == (
        instant,
        WalletClassification.NOT_REQUESTED,
    )


@pytest.mark.parametrize(
    ("nonce", "raw_fresh", "expected_fresh"), [(2, False, True), (5, True, False)]
)
async def test_evaluation_records_detector_profile(
    nonce: int, raw_fresh: bool, expected_fresh: bool
) -> None:
    # Arrange
    analyzer = FakeWalletAnalyzer()
    profile = create_wallet_profile(nonce=nonce, is_fresh=raw_fresh)
    analyzer.register(profile)
    detector = FreshWalletDetector(analyzer, fresh_transaction_boundary=4)
    trade = create_trade_event(size=Decimal("3000"))
    expected = replace(profile, is_fresh=expected_fresh, fresh_threshold=4)

    # Act
    result = await detector.evaluate(trade, evaluated_at=datetime(2026, 1, 2, tzinfo=UTC))

    # Assert
    assert result.profile == expected


async def test_signal_log_truncates_long_market(caplog: pytest.LogCaptureFixture) -> None:
    # Arrange
    analyzer = FakeWalletAnalyzer()
    analyzer.register(create_wallet_profile())
    detector = FreshWalletDetector(analyzer)
    trade = create_trade_event(market_id="abcdefghijklmnop", size=Decimal("3000"))

    # Act
    with caplog.at_level(logging.INFO, logger="polymarket_insider_tracker.detector.fresh_wallet"):
        await detector.evaluate(trade, evaluated_at=datetime(2026, 1, 2, tzinfo=UTC))

    # Assert
    assert caplog.messages == [
        "Fresh wallet signal: wallet=0x12345678..., market=abcdefghij..., size=1500.0, confidence=0.50"
    ]


def test_legacy_warning_uses_caller_stacklevel(monkeypatch: pytest.MonkeyPatch) -> None:
    # Arrange
    levels: list[int] = []

    def record_warning(_message: str, _category: type[Warning], stacklevel: int = 1) -> None:
        levels.append(stacklevel)

    monkeypatch.setattr(warnings, "warn", record_warning)

    # Act
    FreshWalletDetector(FakeWalletAnalyzer(), max_nonce=5)

    # Assert
    assert levels == [4]
