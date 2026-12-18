"""Behavioral boundaries for provider row parsing and stable identities."""

import hashlib
import json
from decimal import Decimal

import pytest
from hypothesis import given
from hypothesis import strategies as st

from polymarket_insider_tracker.ingestor.trade_rows import (
    InvalidRow,
    RowDisposition,
    TradeObservation,
    canonical_decimal,
    classify_observation,
    parse_trade_row,
    row_hash,
)
from tests.fakes.trades import trade_row

NOW = 1_788_983_720


def test_hash_serializes_non_json_values_as_strings() -> None:
    # Arrange
    raw = {"value": Decimal("1.20")}
    expected = hashlib.sha256(b'{"value":"1.20"}').hexdigest()

    # Act
    actual = row_hash(raw)

    # Assert
    assert actual == expected


@pytest.mark.parametrize("value", [True, False, None])
def test_decimal_rejects_non_numeric_values(value: object) -> None:
    # Arrange
    row = trade_row(timestamp=NOW)
    row["price"] = value

    # Act
    actual = parse_trade_row(row, now=NOW)

    # Assert
    if not isinstance(actual, InvalidRow):
        pytest.fail("expected InvalidRow")
    assert actual.disposition is RowDisposition.INVALID_PRICE


@pytest.mark.parametrize(("key", "value"), [("name", 123), ("slug", None)])
def test_non_text_optional_fields_are_empty(key: str, value: object) -> None:
    # Arrange
    row = trade_row(timestamp=NOW)
    row[key] = value

    # Act
    actual = parse_trade_row(row, now=NOW)

    # Assert
    if not isinstance(actual, TradeObservation):
        pytest.fail("expected TradeObservation")
    assert getattr(actual.event, {"name": "trader_name", "slug": "market_slug"}[key]) == ""


def test_zero_timestamp_is_valid() -> None:
    # Arrange
    row = trade_row(timestamp=0)

    # Act
    actual = parse_trade_row(row, now=NOW)

    # Assert
    if not isinstance(actual, TradeObservation):
        pytest.fail("expected TradeObservation")
    assert actual.provider_timestamp == 0


def test_provided_outcome_index_one_is_preserved() -> None:
    # Arrange
    row = trade_row(timestamp=NOW, outcome="No", outcome_index=1)

    # Act
    actual = parse_trade_row(row, now=NOW)

    # Assert
    if not isinstance(actual, TradeObservation):
        pytest.fail("expected TradeObservation")
    assert actual.event.outcome_index == 1


def test_identity_uses_lowercase_wallet_and_pipe_separators() -> None:
    # Arrange
    row = trade_row(timestamp=NOW, price="0.50", size="10.0")
    row["proxyWallet"] = "0xAB"
    identity = "|".join(
        (str(row["transactionHash"]), "0xab", "0xmarket", "asset-yes", "BUY", "0.5", "10", str(NOW))
    )
    expected = hashlib.sha256(identity.encode()).hexdigest()

    # Act
    actual = parse_trade_row(row, now=NOW)

    # Assert
    if not isinstance(actual, TradeObservation):
        pytest.fail("expected TradeObservation")
    assert actual.identity == expected


@pytest.mark.parametrize("raw", [["not", "an", "object"], trade_row(timestamp=NOW + 61)])
def test_invalid_row_retains_hash_of_original_input(raw: object) -> None:
    # Arrange
    expected = row_hash(raw)

    # Act
    actual = parse_trade_row(raw, now=NOW)

    # Assert
    if not isinstance(actual, InvalidRow):
        pytest.fail("expected InvalidRow")
    assert actual.row_hash == expected


def test_floor_boundary_is_included() -> None:
    # Arrange
    observation = parse_trade_row(trade_row(timestamp=NOW), now=NOW)
    if not isinstance(observation, TradeObservation):
        pytest.fail("valid row failed to parse")

    # Act
    actual = classify_observation(observation, cutoff=NOW, floor=NOW, retained=set[str]())

    # Assert
    assert actual is RowDisposition.EMITTED


@given(st.integers(min_value=-(10**12), max_value=10**12), st.integers(min_value=0, max_value=6))
def test_decimal_canonicalization_round_trips(coefficient: int, places: int) -> None:
    # Arrange
    value = Decimal(coefficient).scaleb(-places)

    # Act
    rendered = canonical_decimal(value)

    # Assert
    assert Decimal(rendered) == value


@given(st.integers(min_value=0, max_value=NOW))
def test_timestamp_string_and_integer_have_identical_identity(timestamp: int) -> None:
    # Arrange
    numeric = trade_row(timestamp=timestamp)
    text = dict(numeric, timestamp=str(timestamp))

    # Act
    first = parse_trade_row(numeric, now=NOW)
    second = parse_trade_row(text, now=NOW)

    # Assert
    if not isinstance(first, TradeObservation):
        pytest.fail("expected TradeObservation")
    if not isinstance(second, TradeObservation):
        pytest.fail("expected TradeObservation")
    assert first.identity == second.identity


@given(st.sampled_from(["²", "³", "¹"]))
def test_non_decimal_digit_timestamp_is_rejected_without_raising(timestamp: str) -> None:
    # Arrange
    row = trade_row(timestamp=NOW)
    row["timestamp"] = timestamp

    # Act
    actual = parse_trade_row(row, now=NOW)

    # Assert
    if not isinstance(actual, InvalidRow):
        pytest.fail("expected InvalidRow")
    assert actual.disposition is RowDisposition.INVALID_TIMESTAMP


def test_large_integer_hash_preserves_nested_values_and_json_rules() -> None:
    # Arrange
    huge = 1 << 14300
    raw = {"z": huge, "a": [Decimal("1.2"), 1 << 13999, 1 << 14000]}
    safe = {
        "z": {"$integer_hex": hex(huge)},
        "a": [Decimal("1.2"), 1 << 13999, {"$integer_hex": hex(1 << 14000)}],
    }
    rendered = json.dumps(safe, sort_keys=True, separators=(",", ":"), default=str)

    # Act
    actual = row_hash(raw)

    # Assert
    assert actual == hashlib.sha256(rendered.encode()).hexdigest()


def test_price_above_one_is_invalid() -> None:
    # Arrange
    row = trade_row(timestamp=NOW, price="1.01")

    # Act
    actual = parse_trade_row(row, now=NOW)

    # Assert
    if not isinstance(actual, InvalidRow):
        pytest.fail("expected InvalidRow")
    assert actual.disposition is RowDisposition.INVALID_PRICE


def test_last_supported_datetime_timestamp_is_valid() -> None:
    # Arrange
    timestamp = 253402300799
    row = trade_row(timestamp=timestamp)

    # Act
    actual = parse_trade_row(row, now=timestamp)

    # Assert
    assert isinstance(actual, TradeObservation)


def test_unrepresentable_datetime_retains_original_row_hash() -> None:
    # Arrange
    timestamp = 253402300800
    row = trade_row(timestamp=timestamp)

    # Act
    actual = parse_trade_row(row, now=timestamp)

    # Assert
    if not isinstance(actual, InvalidRow):
        pytest.fail("expected InvalidRow")
    assert actual.row_hash == row_hash(row)


def test_canonical_decimal_preserves_infinity_spelling() -> None:
    # Arrange
    value = Decimal("Infinity")

    # Act
    rendered = canonical_decimal(value)

    # Assert
    assert rendered == "Infinity"
