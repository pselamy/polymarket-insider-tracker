"""Strict provider row parsing, composite identity, dispositions, and outcome repair."""

from __future__ import annotations

import dataclasses
import hashlib
import json
from datetime import UTC, datetime
from decimal import Decimal

import pytest
from hypothesis import given
from hypothesis import strategies as st

from polymarket_insider_tracker.ingestor.trade_rows import (
    CLOCK_SKEW_ALLOWANCE_SECONDS,
    IDENTITY_FIELDS,
    InvalidRow,
    OutcomeResolution,
    RowDisposition,
    TradeObservation,
    canonical_decimal,
    classify_observation,
    parse_trade_row,
    repair_outcome,
    zero_disposition_counts,
)
from tests.fakes.trades import (
    MALFORMED_NUMERIC_CASES,
    market_metadata,
    synthetic_transaction,
    synthetic_wallet,
    trade_row,
)

NOW = 1_788_983_720


@pytest.mark.parametrize("value", ["²", "١٢٣", "9" * 5000])
def test_invalid_digit_timestamp_is_invalid(value: str) -> None:
    # Arrange
    row = trade_row(timestamp=NOW)
    row["timestamp"] = value

    # Act
    result = parse_trade_row(row, now=NOW)

    # Assert
    assert isinstance(result, InvalidRow)


@pytest.mark.parametrize("value", ["²", "١٢٣", "9" * 5000])
def test_invalid_digit_timestamp_is_invalid_detail(value: str) -> None:
    # Arrange
    row = trade_row(timestamp=NOW)
    row["timestamp"] = value

    # Act
    result = parse_trade_row(row, now=NOW)

    # Assert
    if not isinstance(result, InvalidRow):
        pytest.fail("expected InvalidRow")
    assert result.disposition is RowDisposition.INVALID_TIMESTAMP


@given(
    st.sampled_from(
        IDENTITY_FIELDS
        + ("outcome", "outcomeIndex", "slug", "eventSlug", "title", "name", "pseudonym")
    ),
    st.text(),
)
def test_arbitrary_text_field_always_returns_a_row_result(field: str, value: str) -> None:
    # Arrange
    row = trade_row(timestamp=NOW)
    row[field] = value

    # Act
    result = parse_trade_row(row, now=NOW)

    # Assert
    assert isinstance(result, (TradeObservation, InvalidRow))


def _parse(row: object, *, now: int = NOW) -> TradeObservation | InvalidRow:
    return parse_trade_row(row, now=now)


def _observation(row: dict[str, object]) -> TradeObservation:
    parsed = _parse(row)
    assert isinstance(parsed, TradeObservation)
    return parsed


class TestStrictParsing:
    def test_the_first_failing_identity_field_in_order_names_the_invalid_row(self) -> None:
        # Arrange
        row = trade_row(timestamp=NOW - 5)
        row["price"] = "not-a-number"
        row["asset"] = ""

        # Act
        parsed = _parse(row)

        # Assert
        assert isinstance(parsed, InvalidRow)

    def test_the_first_failing_identity_field_in_order_names_the_invalid_row_case_2(self) -> None:
        # Arrange
        row = trade_row(timestamp=NOW - 5)
        row["price"] = "not-a-number"
        row["asset"] = ""

        # Act
        parsed = _parse(row)

        # Assert
        if not isinstance(parsed, InvalidRow):
            pytest.fail("expected InvalidRow")
        assert parsed.field == "asset"

    def test_the_first_failing_identity_field_in_order_names_the_invalid_row_case_2_part_2(
        self,
    ) -> None:
        # Arrange
        row = trade_row(timestamp=NOW - 5)
        row["price"] = "not-a-number"
        row["asset"] = ""

        # Act
        parsed = _parse(row)

        # Assert
        if not isinstance(parsed, InvalidRow):
            pytest.fail("expected InvalidRow")
        assert parsed.disposition == RowDisposition.INVALID_ASSET

    @pytest.mark.parametrize(
        ("field", "expected"),
        [
            ("trade_id", synthetic_transaction(7)),
            ("wallet_address", synthetic_wallet(3)),
            ("market_id", "0xmarket"),
            ("asset_id", "asset-yes"),
            ("side", "BUY"),
            ("price", Decimal("0.65")),
            ("size", Decimal("5000")),
            ("timestamp", datetime.fromtimestamp(NOW - 5, tz=UTC)),
            ("outcome", "Yes"),
            ("outcome_index", 0),
            ("market_slug", "synthetic-market"),
            ("event_slug", "synthetic-event"),
            ("event_title", "Synthetic market?"),
            ("trader_name", "Trader"),
            ("trader_pseudonym", "Pseudo"),
        ],
    )
    def test_valid_row_preserves_event_field(self, field: str, expected: object) -> None:
        # Arrange
        row = trade_row(timestamp=NOW - 5, transaction=7, wallet=3, price="0.65", size="5000")
        row.update({"name": "Trader", "pseudonym": "Pseudo"})

        # Act
        observation = _observation(row)

        # Assert
        assert getattr(observation.event, field) == expected

    @pytest.mark.parametrize(
        ("field", "expected"),
        [
            ("provider_timestamp", NOW - 5),
            ("outcome_resolution", OutcomeResolution.PROVIDED),
            ("outcome_known", True),
            ("repaired", False),
        ],
    )
    def test_valid_row_preserves_observation_field(self, field: str, expected: object) -> None:
        # Arrange
        row = trade_row(timestamp=NOW - 5, transaction=7, wallet=3, price="0.65", size="5000")
        row.update({"name": "Trader", "pseudonym": "Pseudo"})

        # Act
        observation = _observation(row)

        # Assert
        assert getattr(observation, field) == expected

    def test_valid_row_preserves_every_field_case_17(self) -> None:
        # Arrange
        row = trade_row(timestamp=NOW - 5, transaction=7, wallet=3, price="0.65", size="5000")
        row.update({"name": "Trader", "pseudonym": "Pseudo"})

        # Act
        observation = _observation(row)

        # Assert
        assert len(observation.identity) == 64

    def test_valid_row_preserves_every_field_case_18(self) -> None:
        # Arrange
        row = trade_row(timestamp=NOW - 5, transaction=7, wallet=3, price="0.65", size="5000")
        row.update({"name": "Trader", "pseudonym": "Pseudo"})

        # Act
        observation = _observation(row)

        # Assert
        assert int(observation.identity, 16) >= 0

    def test_identity_fields_are_exactly_the_documented_ones(self) -> None:
        # Arrange
        # Act
        # Assert
        assert IDENTITY_FIELDS == (
            "transactionHash",
            "proxyWallet",
            "conditionId",
            "asset",
            "side",
            "price",
            "size",
            "timestamp",
        )

    @pytest.mark.parametrize("missing", IDENTITY_FIELDS)
    def test_missing_identity_field_is_invalid_per_field(self, missing: str) -> None:
        # Arrange
        row = trade_row(timestamp=NOW)
        del row[missing]

        # Act
        parsed = _parse(row)

        # Assert
        assert parsed == InvalidRow(
            disposition=RowDisposition(f"invalid:{missing}"),
            field=missing,
            row_hash=hashlib.sha256(
                json.dumps(row, sort_keys=True, separators=(",", ":")).encode()
            ).hexdigest(),
        )

    @pytest.mark.parametrize(
        ("field", "value"),
        [
            ("transactionHash", ""),
            ("proxyWallet", 12),
            ("conditionId", None),
            ("asset", ""),
            ("side", "HOLD"),
        ]
        + MALFORMED_NUMERIC_CASES,
    )
    def test_malformed_identity_field_is_invalid(self, field: str, value: object) -> None:
        # Arrange
        row = trade_row(timestamp=NOW)
        row[field] = value

        # Act
        parsed = _parse(row)

        # Assert
        assert isinstance(parsed, InvalidRow)

    @pytest.mark.parametrize(
        ("field", "value"),
        [
            ("transactionHash", ""),
            ("proxyWallet", 12),
            ("conditionId", None),
            ("asset", ""),
            ("side", "HOLD"),
        ]
        + MALFORMED_NUMERIC_CASES,
    )
    def test_malformed_identity_field_is_invalid_case_2(self, field: str, value: object) -> None:
        # Arrange
        row = trade_row(timestamp=NOW)
        row[field] = value

        # Act
        parsed = _parse(row)

        # Assert
        if not isinstance(parsed, InvalidRow):
            pytest.fail("expected InvalidRow")
        assert parsed.disposition is RowDisposition(f"invalid:{field}")

    @pytest.mark.parametrize(
        ("field", "value"),
        [
            ("transactionHash", ""),
            ("proxyWallet", 12),
            ("conditionId", None),
            ("asset", ""),
            ("side", "HOLD"),
        ]
        + MALFORMED_NUMERIC_CASES,
    )
    def test_malformed_identity_field_is_invalid_case_3(self, field: str, value: object) -> None:
        # Arrange
        row = trade_row(timestamp=NOW)
        row[field] = value

        # Act
        parsed = _parse(row)

        # Assert
        if not isinstance(parsed, InvalidRow):
            pytest.fail("expected InvalidRow")
        assert parsed.field == field

    def test_side_is_case_normalized_but_never_defaulted(self) -> None:
        # Arrange
        row = trade_row(timestamp=NOW, side="sell")

        # Act
        actual = _observation(row).event.side

        # Assert
        assert actual == "SELL"

    def test_digit_string_timestamp_is_accepted(self) -> None:
        # Arrange
        row = trade_row(timestamp=NOW)
        row["timestamp"] = str(NOW - 1)

        # Act
        actual = _observation(row).provider_timestamp

        # Assert
        assert actual == NOW - 1

    def test_non_object_row_is_invalid_schema(self) -> None:
        # Arrange
        # Act
        parsed = _parse(["not", "an", "object"])

        # Assert
        assert isinstance(parsed, InvalidRow)

    def test_non_object_row_is_invalid_schema_case_2(self) -> None:
        # Arrange
        # Act
        parsed = _parse(["not", "an", "object"])

        # Assert
        if not isinstance(parsed, InvalidRow):
            pytest.fail("expected InvalidRow")
        assert parsed.disposition is RowDisposition.INVALID_SCHEMA

    def test_non_object_row_is_invalid_schema_case_3(self) -> None:
        # Arrange
        # Act
        parsed = _parse(["not", "an", "object"])

        # Assert
        if not isinstance(parsed, InvalidRow):
            pytest.fail("expected InvalidRow")
        assert parsed.field == "row"

    def test_future_timestamp_beyond_skew_allowance_is_invalid(self) -> None:
        # Arrange
        allowed = _parse(trade_row(timestamp=NOW + CLOCK_SKEW_ALLOWANCE_SECONDS))
        # Act
        _parse(trade_row(timestamp=NOW + CLOCK_SKEW_ALLOWANCE_SECONDS + 1))

        # Assert
        assert isinstance(allowed, TradeObservation)

    def test_future_timestamp_beyond_skew_allowance_is_invalid_case_2(self) -> None:
        # Arrange
        _parse(trade_row(timestamp=NOW + CLOCK_SKEW_ALLOWANCE_SECONDS))
        # Act
        rejected = _parse(trade_row(timestamp=NOW + CLOCK_SKEW_ALLOWANCE_SECONDS + 1))

        # Assert
        assert isinstance(rejected, InvalidRow)

    def test_future_timestamp_beyond_skew_allowance_is_invalid_case_3(self) -> None:
        # Arrange
        _parse(trade_row(timestamp=NOW + CLOCK_SKEW_ALLOWANCE_SECONDS))
        # Act
        rejected = _parse(trade_row(timestamp=NOW + CLOCK_SKEW_ALLOWANCE_SECONDS + 1))

        # Assert
        if not isinstance(rejected, InvalidRow):
            pytest.fail("expected InvalidRow")
        assert rejected.disposition is RowDisposition.INVALID_FUTURE_TIMESTAMP

    def test_future_timestamp_beyond_skew_allowance_is_invalid_case_4(self) -> None:
        # Arrange
        _parse(trade_row(timestamp=NOW + CLOCK_SKEW_ALLOWANCE_SECONDS))
        # Act
        rejected = _parse(trade_row(timestamp=NOW + CLOCK_SKEW_ALLOWANCE_SECONDS + 1))

        # Assert
        if not isinstance(rejected, InvalidRow):
            pytest.fail("expected InvalidRow")
        assert rejected.field == "timestamp"

    def test_invalid_row_diagnostic_is_wallet_free(self) -> None:
        # Arrange
        row = trade_row(timestamp=NOW, wallet=9)
        row["name"] = "Real Name"
        del row["price"]

        # Act
        parsed = _parse(row)

        # Assert
        assert isinstance(parsed, InvalidRow)

    def test_invalid_row_diagnostic_is_wallet_free_case_2(self) -> None:
        # Arrange
        row = trade_row(timestamp=NOW, wallet=9)
        row["name"] = "Real Name"
        del row["price"]

        parsed = _parse(row)

        # Act
        rendered = json.dumps(dataclasses.asdict(parsed))
        # Assert
        assert synthetic_wallet(9) not in rendered

    def test_invalid_row_diagnostic_is_wallet_free_case_3(self) -> None:
        # Arrange
        row = trade_row(timestamp=NOW, wallet=9)
        row["name"] = "Real Name"
        del row["price"]

        parsed = _parse(row)

        # Act
        rendered = json.dumps(dataclasses.asdict(parsed))
        # Assert
        assert "Real Name" not in rendered

    def test_invalid_row_diagnostic_is_wallet_free_case_4(self) -> None:
        # Arrange
        row = trade_row(timestamp=NOW, wallet=9)
        row["name"] = "Real Name"
        del row["price"]

        parsed = _parse(row)

        # Act
        json.dumps(dataclasses.asdict(parsed))
        # Assert
        assert set(dataclasses.asdict(parsed)) == {"disposition", "field", "row_hash"}


class TestCompositeIdentity:
    @pytest.mark.parametrize("field", ["price", "size"])
    def test_signed_zero_spellings_share_an_identity(self, field: str) -> None:
        # Arrange
        positive = trade_row(timestamp=NOW)
        negative = dict(positive)
        positive[field], negative[field] = "0", "-0"

        # Act
        identities = (_observation(positive).identity, _observation(negative).identity)

        # Assert
        assert identities[0] == identities[1]

    @pytest.mark.parametrize("value", ["-0", "-0E-18", "-0E+14", "0E-18"])
    def test_zero_canonicalizes_without_sign_or_exponent(self, value: str) -> None:
        # Arrange
        number = Decimal(value)

        # Act
        rendered = canonical_decimal(number)

        # Assert
        assert rendered == "0"

    def test_decimal_canonicalization_unifies_equivalent_spellings(self) -> None:
        # Arrange
        # Act
        actual = canonical_decimal(Decimal("0.50"))

        # Assert
        assert actual == "0.5"

    def test_decimal_canonicalization_unifies_equivalent_spellings_case_2(self) -> None:
        # Arrange
        # Act
        actual = canonical_decimal(Decimal("100"))

        # Assert
        assert actual == "100"

    def test_decimal_canonicalization_unifies_equivalent_spellings_case_3(self) -> None:
        # Arrange
        # Act
        actual = canonical_decimal(Decimal("1E+2"))

        # Assert
        assert actual == "100"

    def test_decimal_canonicalization_unifies_equivalent_spellings_case_4(self) -> None:
        # Arrange
        # Act
        actual = canonical_decimal(Decimal("10.0"))

        # Assert
        assert actual == "10"

    def test_equivalent_decimal_spellings_share_an_identity(self) -> None:
        # Arrange
        first = _observation(trade_row(timestamp=NOW, price="0.50", size="10.0"))
        # Act
        second = _observation(trade_row(timestamp=NOW, price=0.5, size=10))

        # Assert
        assert first.identity == second.identity

    def test_wallet_case_is_ignored_in_identity_but_preserved_in_event(self) -> None:
        # Arrange
        upper = trade_row(timestamp=NOW)
        upper["proxyWallet"] = "0x" + "AB" * 20
        lower = trade_row(timestamp=NOW)
        lower["proxyWallet"] = "0x" + "ab" * 20

        # Act
        actual = _observation(upper).identity
        expected = _observation(lower).identity

        # Assert
        assert actual == expected

    def test_wallet_case_is_ignored_in_identity_but_preserved_in_event_case_2(self) -> None:
        # Arrange
        upper = trade_row(timestamp=NOW)
        upper["proxyWallet"] = "0x" + "AB" * 20
        lower = trade_row(timestamp=NOW)
        lower["proxyWallet"] = "0x" + "ab" * 20

        # Act
        actual = _observation(upper).event.wallet_address

        # Assert
        assert actual == "0x" + "AB" * 20

    def test_maker_and_taker_rows_sharing_a_transaction_are_distinct(self) -> None:
        # Arrange
        taker = _observation(trade_row(timestamp=NOW, transaction=1, wallet=1, side="BUY"))
        # Act
        maker = _observation(trade_row(timestamp=NOW, transaction=1, wallet=2, side="SELL"))

        # Assert
        assert taker.event.trade_id == maker.event.trade_id

    def test_maker_and_taker_rows_sharing_a_transaction_are_distinct_case_2(self) -> None:
        # Arrange
        taker = _observation(trade_row(timestamp=NOW, transaction=1, wallet=1, side="BUY"))
        # Act
        maker = _observation(trade_row(timestamp=NOW, transaction=1, wallet=2, side="SELL"))

        # Assert
        assert taker.identity != maker.identity

    def test_exact_repeat_has_an_equal_identity(self) -> None:
        # Arrange
        row = trade_row(timestamp=NOW, transaction=4, wallet=4)

        # Act
        actual = _observation(row).identity
        expected = _observation(dict(row)).identity

        # Assert
        assert actual == expected

    @pytest.mark.parametrize(
        "change",
        [
            {"timestamp": NOW + 1},
            {"price": "0.51"},
            {"size": "11"},
            {"asset": "asset-no"},
            {"conditionId": "0xother"},
            {"side": "SELL"},
        ],
    )
    def test_any_identity_tuple_difference_is_a_distinct_observation(
        self, change: dict[str, object]
    ) -> None:
        # Arrange
        base = trade_row(timestamp=NOW)
        changed = dict(base, **change)

        # Act
        actual = _observation(base).identity
        expected = _observation(changed).identity

        # Assert
        assert actual != expected

    def test_outcome_index_is_not_part_of_identity(self) -> None:
        # Arrange
        placeholder = _observation(trade_row(timestamp=NOW, outcome_index=999))
        corrected = _observation(trade_row(timestamp=NOW, outcome_index=1))
        # Act
        _observation(trade_row(timestamp=NOW, outcome=None, outcome_index=None))

        # Assert
        assert placeholder.identity == corrected.identity

    def test_outcome_index_is_not_part_of_identity_part_2(self) -> None:
        # Arrange
        _observation(trade_row(timestamp=NOW, outcome_index=999))
        corrected = _observation(trade_row(timestamp=NOW, outcome_index=1))
        # Act
        without = _observation(trade_row(timestamp=NOW, outcome=None, outcome_index=None))

        # Assert
        assert corrected.identity == without.identity


class TestOutcomeRepair:
    def test_missing_outcome_is_repaired_from_the_token_matching_asset(self) -> None:
        # Arrange
        # Act
        observation = _observation(trade_row(timestamp=NOW, outcome=None, outcome_index=None))
        # Assert
        assert observation.outcome_resolution is OutcomeResolution.UNKNOWN

    def test_missing_outcome_is_repaired_from_the_token_matching_asset_case_2(self) -> None:
        # Arrange
        observation = _observation(trade_row(timestamp=NOW, outcome=None, outcome_index=None))

        # Act
        repaired = repair_outcome(
            observation, market_metadata(("asset-no", "No"), ("asset-yes", "Yes"))
        )

        # Assert
        assert repaired.event.outcome == "Yes"

    def test_missing_outcome_is_repaired_from_the_token_matching_asset_case_3(self) -> None:
        # Arrange
        observation = _observation(trade_row(timestamp=NOW, outcome=None, outcome_index=None))

        # Act
        repaired = repair_outcome(
            observation, market_metadata(("asset-no", "No"), ("asset-yes", "Yes"))
        )

        # Assert
        assert repaired.event.outcome_index == 1

    def test_missing_outcome_is_repaired_from_the_token_matching_asset_case_4(self) -> None:
        # Arrange
        observation = _observation(trade_row(timestamp=NOW, outcome=None, outcome_index=None))

        # Act
        repaired = repair_outcome(
            observation, market_metadata(("asset-no", "No"), ("asset-yes", "Yes"))
        )

        # Assert
        assert repaired.outcome_resolution is OutcomeResolution.REPAIRED

    def test_missing_outcome_is_repaired_from_the_token_matching_asset_case_5(self) -> None:
        # Arrange
        observation = _observation(trade_row(timestamp=NOW, outcome=None, outcome_index=None))

        # Act
        repaired = repair_outcome(
            observation, market_metadata(("asset-no", "No"), ("asset-yes", "Yes"))
        )

        # Assert
        assert repaired.repaired is True

    def test_missing_outcome_is_repaired_from_the_token_matching_asset_case_6(self) -> None:
        # Arrange
        observation = _observation(trade_row(timestamp=NOW, outcome=None, outcome_index=None))

        # Act
        repaired = repair_outcome(
            observation, market_metadata(("asset-no", "No"), ("asset-yes", "Yes"))
        )

        # Assert
        assert repaired.outcome_known is True

    def test_missing_outcome_is_repaired_from_the_token_matching_asset_case_7(self) -> None:
        # Arrange
        observation = _observation(trade_row(timestamp=NOW, outcome=None, outcome_index=None))

        # Act
        repaired = repair_outcome(
            observation, market_metadata(("asset-no", "No"), ("asset-yes", "Yes"))
        )

        # Assert
        assert repaired.identity == observation.identity

    def test_missing_outcome_is_repaired_from_the_token_matching_asset_case_8(self) -> None:
        # Arrange
        observation = _observation(trade_row(timestamp=NOW, outcome=None, outcome_index=None))

        # Act
        repaired = repair_outcome(
            observation, market_metadata(("asset-no", "No"), ("asset-yes", "Yes"))
        )

        # Assert
        assert repaired.event.price == observation.event.price

    def test_absent_metadata_leaves_the_outcome_unknown(self) -> None:
        # Arrange
        observation = _observation(trade_row(timestamp=NOW, outcome=None, outcome_index=None))

        # Act
        unrepaired = repair_outcome(observation, None)

        # Assert
        assert unrepaired.event.outcome == ""

    def test_absent_metadata_leaves_the_outcome_unknown_case_2(self) -> None:
        # Arrange
        observation = _observation(trade_row(timestamp=NOW, outcome=None, outcome_index=None))

        # Act
        unrepaired = repair_outcome(observation, None)

        # Assert
        assert unrepaired.event.outcome_index == 0

    def test_absent_metadata_leaves_the_outcome_unknown_case_3(self) -> None:
        # Arrange
        observation = _observation(trade_row(timestamp=NOW, outcome=None, outcome_index=None))

        # Act
        unrepaired = repair_outcome(observation, None)

        # Assert
        assert unrepaired.outcome_resolution is OutcomeResolution.UNKNOWN

    def test_absent_metadata_leaves_the_outcome_unknown_case_4(self) -> None:
        # Arrange
        observation = _observation(trade_row(timestamp=NOW, outcome=None, outcome_index=None))

        # Act
        unrepaired = repair_outcome(observation, None)

        # Assert
        assert unrepaired.outcome_known is False

    def test_absent_metadata_leaves_the_outcome_unknown_case_5(self) -> None:
        # Arrange
        observation = _observation(trade_row(timestamp=NOW, outcome=None, outcome_index=None))

        # Act
        unrepaired = repair_outcome(observation, None)

        # Assert
        assert unrepaired.repaired is False

    def test_metadata_without_a_matching_token_never_invents_an_outcome(self) -> None:
        # Arrange
        observation = _observation(trade_row(timestamp=NOW, outcome=None, outcome_index=None))

        # Act
        unrepaired = repair_outcome(observation, market_metadata(("other-token", "Maybe")))

        # Assert
        assert unrepaired.outcome_resolution is OutcomeResolution.UNKNOWN

    def test_metadata_without_a_matching_token_never_invents_an_outcome_case_2(self) -> None:
        # Arrange
        observation = _observation(trade_row(timestamp=NOW, outcome=None, outcome_index=None))

        # Act
        unrepaired = repair_outcome(observation, market_metadata(("other-token", "Maybe")))

        # Assert
        assert unrepaired.event.outcome == ""

    def test_provided_outcome_is_never_overwritten(self) -> None:
        # Arrange
        observation = _observation(trade_row(timestamp=NOW, outcome="Yes", outcome_index=0))

        # Act
        repaired = repair_outcome(observation, market_metadata(("asset-yes", "Different")))

        # Assert
        assert repaired is observation

    def test_provided_outcome_is_never_overwritten_case_2(self) -> None:
        # Arrange
        observation = _observation(trade_row(timestamp=NOW, outcome="Yes", outcome_index=0))

        # Act
        repaired = repair_outcome(observation, market_metadata(("asset-yes", "Different")))

        # Assert
        assert repaired.outcome_resolution is OutcomeResolution.PROVIDED

    def test_outcome_index_alone_is_unknown_and_repairable(self) -> None:
        # Arrange
        # Act
        observation = _observation(trade_row(timestamp=NOW, outcome=None, outcome_index=1))

        # Assert
        assert observation.outcome_resolution is OutcomeResolution.UNKNOWN

    def test_outcome_index_alone_is_unknown_and_repairable_case_2(self) -> None:
        # Arrange
        # Act
        observation = _observation(trade_row(timestamp=NOW, outcome=None, outcome_index=1))

        # Assert
        assert observation.event.outcome == ""

    def test_outcome_index_alone_is_unknown_and_repairable_case_3(self) -> None:
        # Arrange
        # Act
        observation = _observation(trade_row(timestamp=NOW, outcome=None, outcome_index=1))

        # Assert
        assert observation.event.outcome_index == 0

    def test_outcome_text_without_index_is_repaired_as_a_complete_pair(self) -> None:
        # Arrange
        observation = _observation(trade_row(timestamp=NOW, outcome="No", outcome_index=None))

        # Act
        repair_outcome(observation, market_metadata(("asset-no", "No"), ("asset-yes", "Yes")))

        # Assert
        assert observation.outcome_resolution is OutcomeResolution.UNKNOWN

    def test_outcome_text_without_index_is_repaired_as_a_complete_pair_case_2(self) -> None:
        # Arrange
        observation = _observation(trade_row(timestamp=NOW, outcome="No", outcome_index=None))

        # Act
        repaired = repair_outcome(
            observation, market_metadata(("asset-no", "No"), ("asset-yes", "Yes"))
        )

        # Assert
        assert repaired.event.outcome == "Yes"

    def test_outcome_text_without_index_is_repaired_as_a_complete_pair_case_2_part_2(self) -> None:
        # Arrange
        observation = _observation(trade_row(timestamp=NOW, outcome="No", outcome_index=None))

        # Act
        repaired = repair_outcome(
            observation, market_metadata(("asset-no", "No"), ("asset-yes", "Yes"))
        )

        # Assert
        assert repaired.event.outcome_index == 1

    def test_outcome_text_without_index_is_repaired_as_a_complete_pair_case_3(self) -> None:
        # Arrange
        observation = _observation(trade_row(timestamp=NOW, outcome="No", outcome_index=None))

        # Act
        repaired = repair_outcome(
            observation, market_metadata(("asset-no", "No"), ("asset-yes", "Yes"))
        )

        # Assert
        assert repaired.outcome_resolution is OutcomeResolution.REPAIRED

    def test_placeholder_outcome_index_is_unknown_and_repairable(self) -> None:
        # Arrange
        # Act
        observation = _observation(trade_row(timestamp=NOW, outcome="Yes", outcome_index=999))

        # Assert
        assert observation.outcome_resolution is OutcomeResolution.UNKNOWN

    def test_placeholder_outcome_index_is_unknown_and_repairable_case_2(self) -> None:
        # Arrange
        # Act
        observation = _observation(trade_row(timestamp=NOW, outcome="Yes", outcome_index=999))

        # Assert
        assert observation.event.outcome_index == 0

    def test_placeholder_outcome_index_is_unknown_and_repairable_case_3(self) -> None:
        # Arrange
        observation = _observation(trade_row(timestamp=NOW, outcome="Yes", outcome_index=999))

        # Act
        repaired = repair_outcome(
            observation, market_metadata(("asset-no", "No"), ("asset-yes", "Yes"))
        )

        # Assert
        assert repaired.outcome_resolution is OutcomeResolution.REPAIRED

    def test_placeholder_outcome_index_is_unknown_and_repairable_case_4(self) -> None:
        # Arrange
        observation = _observation(trade_row(timestamp=NOW, outcome="Yes", outcome_index=999))

        # Act
        repaired = repair_outcome(
            observation, market_metadata(("asset-no", "No"), ("asset-yes", "Yes"))
        )

        # Assert
        assert repaired.event.outcome == "Yes"

    def test_placeholder_outcome_index_is_unknown_and_repairable_case_5(self) -> None:
        # Arrange
        observation = _observation(trade_row(timestamp=NOW, outcome="Yes", outcome_index=999))

        # Act
        repaired = repair_outcome(
            observation, market_metadata(("asset-no", "No"), ("asset-yes", "Yes"))
        )

        # Assert
        assert repaired.event.outcome_index == 1

    def test_placeholder_outcome_index_is_unknown_and_repairable_case_6(self) -> None:
        # Arrange
        observation = _observation(trade_row(timestamp=NOW, outcome="Yes", outcome_index=999))

        # Act
        repaired = repair_outcome(
            observation, market_metadata(("asset-no", "No"), ("asset-yes", "Yes"))
        )

        # Assert
        assert repaired.identity == observation.identity


class TestDispositions:
    def test_every_documented_disposition_exists_once(self) -> None:
        # Arrange
        # Act
        # Assert
        assert [disposition.value for disposition in RowDisposition] == [
            "emitted",
            "duplicate",
            "padding",
            "anchor-history",
            "deferred:future-cycle",
            "invalid:transactionHash",
            "invalid:proxyWallet",
            "invalid:conditionId",
            "invalid:asset",
            "invalid:side",
            "invalid:price",
            "invalid:size",
            "invalid:timestamp",
            "invalid:future-timestamp",
            "invalid:schema",
        ]

    def test_every_documented_disposition_exists_once_case_2(self) -> None:
        # Arrange
        # Act
        actual = zero_disposition_counts()

        # Assert
        assert actual == dict.fromkeys(RowDisposition, 0)

    def test_every_documented_disposition_exists_once_case_3(self) -> None:
        # Arrange
        # Act
        # Assert
        assert [resolution.value for resolution in OutcomeResolution] == [
            "provided",
            "repaired",
            "unknown",
        ]

    def test_classification_is_mutually_exclusive_and_ordered(self) -> None:
        # Arrange
        observation = _observation(trade_row(timestamp=NOW))
        retained = {observation.identity}

        deferred = classify_observation(
            observation, cutoff=NOW - 1, floor=NOW - 100, retained=retained
        )
        classify_observation(observation, cutoff=NOW, floor=NOW + 1, retained=retained)
        classify_observation(observation, cutoff=NOW, floor=NOW - 100, retained=retained)
        # Act
        classify_observation(observation, cutoff=NOW, floor=NOW - 100, retained=set[str]())

        # Assert
        assert deferred is RowDisposition.DEFERRED_FUTURE_CYCLE

    def test_classification_is_mutually_exclusive_and_ordered_case_2(self) -> None:
        # Arrange
        observation = _observation(trade_row(timestamp=NOW))
        retained = {observation.identity}

        classify_observation(observation, cutoff=NOW - 1, floor=NOW - 100, retained=retained)
        padding = classify_observation(observation, cutoff=NOW, floor=NOW + 1, retained=retained)
        classify_observation(observation, cutoff=NOW, floor=NOW - 100, retained=retained)
        # Act
        classify_observation(observation, cutoff=NOW, floor=NOW - 100, retained=set[str]())

        # Assert
        assert padding is RowDisposition.PADDING

    def test_classification_is_mutually_exclusive_and_ordered_case_3(self) -> None:
        # Arrange
        observation = _observation(trade_row(timestamp=NOW))
        retained = {observation.identity}

        classify_observation(observation, cutoff=NOW - 1, floor=NOW - 100, retained=retained)
        classify_observation(observation, cutoff=NOW, floor=NOW + 1, retained=retained)
        duplicate = classify_observation(
            observation, cutoff=NOW, floor=NOW - 100, retained=retained
        )
        # Act
        classify_observation(observation, cutoff=NOW, floor=NOW - 100, retained=set[str]())

        # Assert
        assert duplicate is RowDisposition.DUPLICATE

    def test_classification_is_mutually_exclusive_and_ordered_case_4(self) -> None:
        # Arrange
        observation = _observation(trade_row(timestamp=NOW))
        retained = {observation.identity}

        classify_observation(observation, cutoff=NOW - 1, floor=NOW - 100, retained=retained)
        classify_observation(observation, cutoff=NOW, floor=NOW + 1, retained=retained)
        classify_observation(observation, cutoff=NOW, floor=NOW - 100, retained=retained)
        # Act
        emitted = classify_observation(
            observation, cutoff=NOW, floor=NOW - 100, retained=set[str]()
        )

        # Assert
        assert emitted is RowDisposition.EMITTED

    def test_deferred_row_is_reacquired_once_the_cutoff_reaches_it(self) -> None:
        # Arrange
        observation = _observation(trade_row(timestamp=NOW + 3))

        before = classify_observation(observation, cutoff=NOW, floor=NOW - 100, retained=set[str]())
        # Act
        classify_observation(observation, cutoff=NOW + 3, floor=NOW - 100, retained=set[str]())

        # Assert
        assert before is RowDisposition.DEFERRED_FUTURE_CYCLE

    def test_deferred_row_is_reacquired_once_the_cutoff_reaches_it_case_2(self) -> None:
        # Arrange
        observation = _observation(trade_row(timestamp=NOW + 3))

        classify_observation(observation, cutoff=NOW, floor=NOW - 100, retained=set[str]())
        # Act
        after = classify_observation(
            observation, cutoff=NOW + 3, floor=NOW - 100, retained=set[str]()
        )

        # Assert
        assert after is RowDisposition.EMITTED


@pytest.mark.parametrize("field", ["price", "size"])
@pytest.mark.parametrize("value", ["1e1000000", "1e999999", "-1e999999", "1e-1000000"])
def test_extreme_decimal_is_invalid(field: str, value: str) -> None:
    # Arrange
    row = trade_row(timestamp=NOW)
    row[field] = value

    # Act
    result = parse_trade_row(row, now=NOW)

    # Assert
    assert isinstance(result, InvalidRow)


@pytest.mark.parametrize("field", ["price", "size"])
@pytest.mark.parametrize("value", ["1e1000000", "1e999999", "-1e999999", "1e-1000000"])
def test_extreme_decimal_reports_invalid_field(field: str, value: str) -> None:
    # Arrange
    row = trade_row(timestamp=NOW)
    row[field] = value
    # Act
    result = parse_trade_row(row, now=NOW)

    # Assert
    assert getattr(result, "field", None) == field


@given(st.sampled_from(["price", "size"]), st.one_of(st.text(), st.decimals()))
def test_arbitrary_decimal_input_has_bounded_canonical_form(field: str, value: object) -> None:
    # Arrange
    row = trade_row(timestamp=NOW)
    row[field] = value

    # Act
    result = parse_trade_row(row, now=NOW)
    if isinstance(result, InvalidRow):
        return
    length = len(canonical_decimal(getattr(result.event, field)))

    # Assert
    assert length <= 35


def test_surrogate_in_identity_text_does_not_raise() -> None:
    # Arrange
    row = trade_row(timestamp=NOW)
    row["asset"] = "\ud800"

    # Act
    result = parse_trade_row(row, now=NOW)

    # Assert
    assert isinstance(result, TradeObservation)


def test_timestamp_outside_datetime_range_is_invalid() -> None:
    # Arrange
    row = trade_row(timestamp=253402300800)

    # Act
    result = parse_trade_row(row, now=253402300800)

    # Assert
    assert isinstance(result, InvalidRow)


def test_timestamp_outside_datetime_range_is_invalid_detail() -> None:
    # Arrange
    row = trade_row(timestamp=253402300800)

    # Act
    result = parse_trade_row(row, now=253402300800)

    # Assert
    if not isinstance(result, InvalidRow):
        pytest.fail("expected InvalidRow")
    assert result.field == "timestamp"


def test_oversized_json_integer_is_invalid_without_hash_failure() -> None:
    # Arrange
    row = trade_row(timestamp=NOW)
    row["price"] = 10**5000

    # Act
    result = parse_trade_row(row, now=NOW)

    # Assert
    assert isinstance(result, InvalidRow)


def test_oversized_json_integer_is_invalid_without_hash_failure_detail() -> None:
    # Arrange
    row = trade_row(timestamp=NOW)
    row["price"] = 10**5000

    # Act
    result = parse_trade_row(row, now=NOW)

    # Assert
    if not isinstance(result, InvalidRow):
        pytest.fail("expected InvalidRow")
    assert result.field == "price"


def test_oversized_integer_inside_list_does_not_break_invalid_row_hash() -> None:
    # Arrange
    row = trade_row(timestamp=NOW)
    row["price"] = [10**5000]

    # Act
    result = parse_trade_row(row, now=NOW)

    # Assert
    assert isinstance(result, InvalidRow)


def test_oversized_integer_inside_list_does_not_break_invalid_row_hash_detail() -> None:
    # Arrange
    row = trade_row(timestamp=NOW)
    row["price"] = [10**5000]

    # Act
    result = parse_trade_row(row, now=NOW)

    # Assert
    if not isinstance(result, InvalidRow):
        pytest.fail("expected InvalidRow")
    assert result.field == "price"


@given(st.integers(min_value=0, max_value=10**9), st.integers(min_value=0, max_value=9))
def test_equal_bounded_decimals_have_equal_canonical_text(coefficient: int, scale: int) -> None:
    # Arrange
    first = Decimal(coefficient).scaleb(-scale)
    second = Decimal((int(coefficient == 0), first.as_tuple().digits + (0,), -scale - 1))

    # Act
    rendered = (canonical_decimal(first), canonical_decimal(second))

    # Assert
    assert rendered[0] == rendered[1]
