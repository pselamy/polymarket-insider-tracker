"""Additional fresh-wallet boundary and evaluation invariants."""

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
    detector = FreshWalletDetector(FakeWalletAnalyzer(), fresh_transaction_boundary=boundary)
    profile = create_wallet_profile(nonce=nonce, age_hours=24.0)

    # Act
    fresh = detector._is_wallet_fresh(profile)

    # Assert
    assert fresh == (nonce < boundary)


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
