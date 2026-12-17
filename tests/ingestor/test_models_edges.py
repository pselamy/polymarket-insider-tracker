"""Edge behaviour of the ingestor models: lenient timestamp and date parsing."""

from datetime import UTC, datetime, timedelta

import pytest

from polymarket_insider_tracker.ingestor.models import (
    ClobOrderbook,
    ClobOrderbookLevel,
    Market,
    MarketMetadata,
    Orderbook,
    OrderbookLevel,
    Token,
    TradeEvent,
    derive_category,
)
from tests.fakes.clob import order_book_summary, order_summary


def test_a_non_integer_websocket_timestamp_falls_back_to_receipt_time() -> None:
    before = datetime.now(UTC)
    trade = TradeEvent.from_websocket_message({"timestamp": "2024-01-01T00:00:00Z"})
    after = datetime.now(UTC)
    assert before <= trade.timestamp <= after


def test_an_integer_websocket_timestamp_is_read_as_unix_seconds() -> None:
    trade = TradeEvent.from_websocket_message({"timestamp": 1_700_000_000})
    assert trade.timestamp == datetime(2023, 11, 14, 22, 13, 20, tzinfo=UTC)


def test_a_malformed_cached_date_degrades_to_none_and_receipt_time() -> None:
    before = datetime.now(UTC)
    market = MarketMetadata.from_dict(
        {"condition_id": "0xabc", "end_date": "not-a-date", "last_updated": "also-not-a-date"}
    )
    assert market.end_date is None
    assert before <= market.last_updated <= datetime.now(UTC) + timedelta(seconds=1)


def test_a_cached_market_without_dates_has_no_end_date_and_is_stamped_on_receipt() -> None:
    before = datetime.now(UTC)
    market = MarketMetadata.from_dict({"condition_id": "0xabc"})
    assert market.end_date is None
    assert before <= market.last_updated <= datetime.now(UTC)


def test_a_title_matching_no_keyword_is_categorised_as_other() -> None:
    assert derive_category("zzz qqq xyzzy") == "other"


@pytest.mark.parametrize(
    ("protocol", "name"),
    [
        (ClobOrderbookLevel, "price"),
        (ClobOrderbookLevel, "size"),
        (ClobOrderbook, "market"),
        (ClobOrderbook, "asset_id"),
        (ClobOrderbook, "bids"),
        (ClobOrderbook, "asks"),
        (ClobOrderbook, "tick_size"),
    ],
)
def test_the_clob_protocol_surfaces_declare_no_default_values(protocol: type, name: str) -> None:
    declared = vars(protocol)[name]
    assert isinstance(declared, property)
    assert declared.fget is not None
    assert declared.fget(object()) is None


def test_a_non_list_token_collection_is_rejected() -> None:
    with pytest.raises(TypeError, match="tokens must be a list"):
        Market.from_dict({"condition_id": "0xabc", "tokens": None})
    with pytest.raises(TypeError, match="tokens must be a list"):
        MarketMetadata.from_dict({"condition_id": "0xabc", "tokens": "abc"})


def test_a_non_object_token_entry_is_rejected() -> None:
    with pytest.raises(TypeError, match="token must be an object"):
        Market.from_dict({"condition_id": "0xabc", "tokens": ["abc"]})


def test_a_non_text_end_date_degrades_to_none() -> None:
    assert Market.from_dict({"condition_id": "0xabc", "end_date_iso": 17}).end_date is None


def test_a_non_text_cached_date_is_rejected() -> None:
    with pytest.raises(TypeError, match="ISO timestamp string"):
        MarketMetadata.from_dict({"condition_id": "0xabc", "end_date": 17})


def test_a_cached_volume_that_is_not_json_is_rejected() -> None:
    with pytest.raises(TypeError, match="not a JSON value"):
        MarketMetadata.from_dict({"condition_id": "0xabc", "volume": {"raw": object()}})


def test_a_websocket_outcome_index_must_be_integer_like() -> None:
    assert TradeEvent.from_websocket_message({"outcomeIndex": "1"}).outcome_index == 1
    with pytest.raises(TypeError, match="integer-like"):
        TradeEvent.from_websocket_message({"outcomeIndex": [1]})


@pytest.mark.parametrize("field", ["price", "size"])
def test_orderbook_level_rejects_extreme_provider_decimal(field: str) -> None:
    # Arrange
    data = {"price": "0.5", "size": "10", field: "1e1000000"}

    # Act / Assert
    with pytest.raises(ValueError):
        OrderbookLevel.from_dict(data)


def test_token_rejects_extreme_provider_price() -> None:
    # Arrange
    data = {"token_id": "token", "outcome": "yes", "price": "1e1000000"}

    # Act / Assert
    with pytest.raises(ValueError):
        Token.from_dict(data)


@pytest.mark.parametrize("field", ["price", "size"])
def test_websocket_trade_rejects_extreme_provider_decimal(field: str) -> None:
    # Arrange
    data = {field: "1e1000000"}

    # Act / Assert
    with pytest.raises(ValueError):
        TradeEvent.from_websocket_message(data)


@pytest.mark.parametrize("part", ["bid", "ask", "tick"])
def test_clob_orderbook_rejects_extreme_provider_decimal(part: str) -> None:
    # Arrange
    bad = "1e1000000"
    bid = order_summary(bad if part == "bid" else "0.5", "10")
    ask = order_summary("0.5", bad if part == "ask" else "10")
    book = order_book_summary("market", "token", bad if part == "tick" else "0.01", [bid], [ask])

    # Act / Assert
    with pytest.raises(ValueError):
        Orderbook.from_clob_orderbook(book)
