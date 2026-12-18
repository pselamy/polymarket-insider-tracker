"""Direct contracts for channel text bounds and ordered shortening."""

from dataclasses import replace
from datetime import UTC, datetime
from decimal import Decimal

import pytest
from hypothesis import given
from hypothesis import strategies as st

from polymarket_insider_tracker.alerter._alert_limits import (
    bound_alert,
    discord_fits,
    telegram_length,
)
from polymarket_insider_tracker.detector.models import RiskAssessment
from polymarket_insider_tracker.ingestor.models import TradeEvent


@pytest.fixture
def assessment() -> RiskAssessment:
    trade = TradeEvent(
        market_id="m",
        trade_id="t",
        wallet_address="w",
        side="BUY",
        outcome="outcome",
        outcome_index=0,
        price=Decimal("0.5"),
        size=Decimal("10"),
        timestamp=datetime(2026, 1, 1, tzinfo=UTC),
        asset_id="a",
        event_title="title",
        market_slug="slug",
    )
    return RiskAssessment(trade_event=trade, wallet_address="w", market_id="m", weighted_score=0.5)


@pytest.mark.parametrize(
    ("message", "expected"),
    [
        ("plain😀", 7),
        (r"\*", 1),
        ("*bold*", 4),
        ("_ital_", 4),
        ("`code`", 4),
        ("[😀](long-url)", 2),
        ("\ud800", 1),
        ("", 0),
    ],
)
def test_telegram_visible_units(message: str, expected: int) -> None:
    # Arrange
    # Act
    result = telegram_length(message)
    # Assert
    assert result == expected


@pytest.mark.parametrize(
    ("title", "footer", "name", "value", "expected"),
    [
        (256, 0, 0, 0, True),
        (257, 0, 0, 0, False),
        (0, 2048, 0, 0, True),
        (0, 2049, 0, 0, False),
        (0, 0, 0, 1024, True),
        (0, 0, 0, 1025, False),
        (256, 2048, 2672, 1024, True),
        (256, 2048, 2673, 1024, False),
    ],
)
def test_discord_limits(title: int, footer: int, name: int, value: int, expected: bool) -> None:
    # Arrange
    embed: dict[str, object] = {
        "title": "x" * title,
        "footer": {"text": "x" * footer},
        "fields": [{"name": "x" * name, "value": "x" * value}],
    }
    # Act
    result = discord_fits(embed)
    # Assert
    assert result is expected


@given(high=st.integers(min_value=2, max_value=40), offset=st.integers(min_value=0, max_value=100))
def test_bound_alert_finds_longest_fitting_title(high: int, offset: int) -> None:
    # Arrange
    trade = TradeEvent(
        market_id="m",
        trade_id="t",
        wallet_address="w",
        side="BUY",
        outcome="",
        outcome_index=0,
        price=Decimal("0.5"),
        size=Decimal("10"),
        timestamp=datetime(2026, 1, 1, tzinfo=UTC),
        asset_id="a",
        event_title="x" * high,
    )
    assessment = RiskAssessment(trade_event=trade, wallet_address="w", market_id="m")
    threshold = 1 + offset % (high - 1)
    # Act
    result = bound_alert(
        assessment,
        {},
        lambda a, _: a.trade_event.event_title,
        lambda title: len(title) <= threshold,
        {},
    )
    # Assert
    assert result == "x" * (threshold - 1) + "…"


@pytest.mark.parametrize(
    ("price", "size", "score", "expected"),
    [
        ("0", "0", 0.0, True),
        ("1", "999999999999999", 1.0, True),
        ("1", "999999999999999.9999999999999999", 0.5, False),
        ("0.5", "1000000000000000", 0.5, False),
        ("-0.1", "1", 0.5, False),
        ("1.1", "1", 0.5, False),
        ("0.5", "1", -0.1, False),
        ("0.5", "1", 1.1, False),
        ("NaN", "1", 0.5, False),
        ("0.5", "Infinity", 0.5, False),
    ],
)
def test_domain_boundaries(
    assessment: RiskAssessment, price: str, size: str, score: float, expected: bool
) -> None:
    # Arrange
    trade = replace(assessment.trade_event, price=Decimal(price), size=Decimal(size))
    candidate = replace(assessment, trade_event=trade, weighted_score=score)
    # Act
    result = bound_alert(
        candidate, {"market": "m"}, lambda _a, link: link, lambda _: False, {"market": 1}
    )
    # Assert
    assert (result == {}) is expected


def test_bound_alert_drops_overlong_links(assessment: RiskAssessment) -> None:
    # Arrange
    links = {"market": "😀😀", "wallet": "abc"}
    # Act
    result = bound_alert(
        assessment, links, lambda _a, link: link, lambda _: True, {"market": 3, "wallet": 3}
    )
    # Assert
    assert result == {"wallet": "abc"}


def test_bound_alert_drops_market_if_still_unfitting(assessment: RiskAssessment) -> None:
    # Arrange
    links = {"market": "m", "wallet": "w"}
    # Act
    result = bound_alert(
        assessment, links, lambda _a, link: link, lambda _: False, {"market": 1, "wallet": 1}
    )
    # Assert
    assert result == {"wallet": "w"}


def test_bound_alert_preserves_links_outside_domain(assessment: RiskAssessment) -> None:
    # Arrange
    candidate = replace(assessment, weighted_score=2.0)
    links = {"market": "too long"}
    # Act
    result = bound_alert(candidate, links, lambda _a, link: link, lambda _: False, {"market": 1})
    # Assert
    assert result == links


def test_telegram_length_is_an_integer() -> None:
    # Arrange
    message = "hello"
    # Act
    result = telegram_length(message)
    # Assert
    assert type(result) is int


@pytest.mark.parametrize("field", ["market_slug", "outcome"])
def test_bound_alert_shortens_each_remaining_field(assessment: RiskAssessment, field: str) -> None:
    # Arrange
    trade = replace(assessment.trade_event, event_title="", market_slug="", outcome="")
    trades = {
        "market_slug": replace(trade, market_slug="abcdef"),
        "outcome": replace(trade, outcome="abcdef"),
    }
    expected = {
        "market_slug": replace(trade, market_slug="ab…"),
        "outcome": replace(trade, outcome="ab…"),
    }
    candidate = replace(assessment, trade_event=trades[field])
    # Act
    result = bound_alert(
        candidate, {}, lambda a, _: a.trade_event, lambda t: len(getattr(t, field)) <= 3, {}
    )
    # Assert
    assert result == expected[field]


def test_empty_fields_remain_empty_when_payload_cannot_fit(assessment: RiskAssessment) -> None:
    # Arrange
    trade = replace(assessment.trade_event, event_title="", market_slug="", outcome="")
    candidate = replace(assessment, trade_event=trade)
    # Act
    result = bound_alert(candidate, {}, lambda a, _: a.trade_event, lambda _: False, {})
    # Assert
    assert result == trade


def test_bound_alert_without_market_link_when_payload_cannot_fit(
    assessment: RiskAssessment,
) -> None:
    # Arrange
    links: dict[str, str] = {}
    # Act
    result = bound_alert(assessment, links, lambda _a, link: link, lambda _: False, {})
    # Assert
    assert result == {}


def test_out_of_domain_render_receives_original_assessment(assessment: RiskAssessment) -> None:
    # Arrange
    candidate = replace(assessment, weighted_score=2.0)
    # Act
    result = bound_alert(candidate, {}, lambda a, _: a, lambda _: False, {})
    # Assert
    assert result is candidate


def test_full_length_candidate_keeps_original_text(assessment: RiskAssessment) -> None:
    # Arrange
    trade = replace(assessment.trade_event, event_title="abcdef", market_slug="", outcome="")
    candidate = replace(assessment, trade_event=trade)
    # Act
    result = bound_alert(
        candidate, {}, lambda a, _: a.trade_event.event_title, lambda title: title.endswith("…"), {}
    )
    # Assert
    assert result == "abcd…"


def test_empty_fields_do_not_trigger_payload_checks(assessment: RiskAssessment) -> None:
    # Arrange
    trade = replace(assessment.trade_event, event_title="", market_slug="", outcome="")
    candidate = replace(assessment, trade_event=trade)
    checked: list[str] = []

    def fits(payload: str) -> bool:
        checked.append(payload)
        return False

    # Act
    bound_alert(candidate, {}, lambda _a, _links: "payload", fits, {})
    # Assert
    assert checked == ["payload"]


def test_length_search_observes_its_midpoints(assessment: RiskAssessment) -> None:
    # Arrange
    trade = replace(assessment.trade_event, event_title="abcde", market_slug="", outcome="")
    candidate = replace(assessment, trade_event=trade)
    # Act
    result = bound_alert(
        candidate, {}, lambda a, _: a.trade_event.event_title, lambda text: len(text) == 4, {}
    )
    # Assert
    assert result == "…"
