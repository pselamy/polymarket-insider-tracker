"""Direct contracts for provider decimal parsing and its bounds."""

from decimal import Decimal

import pytest
from hypothesis import given
from hypothesis import strategies as st

from polymarket_insider_tracker.ingestor.numeric_bounds import provider_decimal


@pytest.mark.parametrize(
    ("value", "price", "expected"),
    [
        ("0", True, "0"),
        ("1", True, "1"),
        ("0.000000000000000001", True, "0.000000000000000001"),
        ("999999999999999", False, "999999999999999"),
        ("0e14", False, "0e14"),
        ("1234567890.123456789012345678", False, "1234567890.123456789012345678"),
        (1, True, "1"),
        (0.5, True, "0.5"),
        (Decimal("0.250"), True, "0.250"),
    ],
)
def test_accepts_bounded_numbers(value: object, price: bool, expected: str) -> None:
    # Arrange
    expected_number = Decimal(expected)

    # Act
    result = provider_decimal(value, price=price)

    # Assert
    assert result.as_tuple() == expected_number.as_tuple()


@pytest.mark.parametrize(
    ("value", "price", "message"),
    [
        (True, True, "invalid provider decimal"),
        (False, False, "invalid provider decimal"),
        (None, False, "invalid provider decimal"),
        ([], False, "invalid provider decimal"),
        ("bad", False, "invalid provider decimal"),
        ("NaN", False, "invalid provider decimal"),
        ("Infinity", False, "invalid provider decimal"),
        ("-Infinity", False, "invalid provider decimal"),
        ("12345678901.123456789012345678", False, "provider decimal precision out of range"),
        ("1e-19", False, "provider decimal precision out of range"),
        ("0e15", False, "provider decimal precision out of range"),
        ("-0.1", True, "provider decimal out of range"),
        ("1.000000000000000001", True, "provider decimal out of range"),
        ("1000000000000000", False, "provider decimal out of range"),
        ("1000000000000001", False, "provider decimal out of range"),
    ],
)
def test_rejects_invalid_numbers(value: object, price: bool, message: str) -> None:
    # Arrange
    expected_message = f"^{message}$"

    # Act / Assert
    with pytest.raises(ValueError, match=expected_message):
        provider_decimal(value, price=price)


@given(st.integers(min_value=0, max_value=10**15 - 1))
def test_size_integer_round_trip(value: int) -> None:
    # Arrange
    expected = Decimal(value)

    # Act
    result = provider_decimal(str(value), price=False)

    # Assert
    assert result == expected


@given(st.integers(min_value=0, max_value=10**18))
def test_price_fraction_round_trip(numerator: int) -> None:
    # Arrange
    expected = Decimal(numerator).scaleb(-18)

    # Act
    result = provider_decimal(str(expected), price=True)

    # Assert
    assert result == expected


@given(st.integers(min_value=1, max_value=10**14))
def test_negative_size_is_rejected(magnitude: int) -> None:
    # Arrange
    value = -magnitude

    # Act / Assert
    with pytest.raises(ValueError, match="^provider decimal out of range$"):
        provider_decimal(value, price=False)


def test_rejects_object_with_numeric_string_representation() -> None:
    # Arrange
    class NumericText:
        def __str__(self) -> str:
            return "0.5"

    value = NumericText()

    # Act / Assert
    with pytest.raises(ValueError, match="^invalid provider decimal$"):
        provider_decimal(value, price=True)
