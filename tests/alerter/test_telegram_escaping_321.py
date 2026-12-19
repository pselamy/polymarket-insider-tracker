"""Regression cases for MarkdownV2 position-specific escaping."""

import re
from datetime import UTC, datetime
from decimal import Decimal

import pytest
from hypothesis import given
from hypothesis import strategies as st

from polymarket_insider_tracker.alerter.formatter import AlertFormatter
from polymarket_insider_tracker.detector.models import RiskAssessment
from polymarket_insider_tracker.ingestor.models import TradeEvent


def _alert(title: str, slug: str, wallet: str, outcome: str = "Yes") -> str:
    trade = TradeEvent(
        market_id="m",
        trade_id="t",
        wallet_address=wallet,
        side="BUY",
        outcome=outcome,
        outcome_index=0,
        price=Decimal("0.5"),
        size=Decimal("1"),
        timestamp=datetime.now(UTC),
        asset_id="a",
        event_title=title,
        market_slug=slug,
    )
    assessment = RiskAssessment(trade_event=trade, wallet_address=wallet, market_id="m")
    return AlertFormatter().format(assessment).telegram_markdown


def test_normal_text_backslash_precedes_escaped_underscore() -> None:
    # Arrange
    # Act
    result = _alert(r"\_", "", "wallet")
    # Assert
    assert "\\\\\\_" in result


def test_inline_code_escapes_backslash_and_backtick() -> None:
    # Arrange
    # Act
    result = _alert("title", "", "\\`")
    # Assert
    assert "`\\\\\\``" in result


def test_link_destination_escapes_backslash_and_closing_parenthesis() -> None:
    # Arrange
    # Act
    result = _alert("title", "\\)", "wallet")
    # Assert
    assert "event/\\\\\\))" in result


# This checker recognizes the subset of Telegram MarkdownV2 used by the formatter.
# Escapes are allowed only before ASCII 1..126, as documented by Telegram.
_ESCAPE = r"\\[\x01-\x7e]"
_TEXT = rf"(?:{_ESCAPE}|[^\\_*\[\]()~`>#+=|{{}}.!-])"
_CODE = rf"(?:{_ESCAPE}|[^\\`])"
_URL = rf"(?:{_ESCAPE}|[^\\)])"
_MARKDOWN = re.compile(
    rf"(?:{_TEXT}|\*{_TEXT}*\*|_{_TEXT}*_|`{_CODE}*`|" rf"\[{_TEXT}*\]\({_URL}*\))*"
)


def valid_markdown(text: str) -> bool:
    return _MARKDOWN.fullmatch(text) is not None


@pytest.mark.parametrize(
    "text", ["unescaped.", "dangling\\", "*unclosed", "[text](url\\", "`unclosed"]
)
def test_reference_checker_rejects_invalid_markdown(text: str) -> None:
    # Arrange
    # Act
    result = valid_markdown(text)
    # Assert
    assert not result


@given(title=st.text(), slug=st.text(), outcome=st.text(), wallet=st.text())
def test_arbitrary_unicode_produces_valid_markdown(
    title: str, slug: str, outcome: str, wallet: str
) -> None:
    # Arrange
    # Act
    result = _alert(title, slug, wallet, outcome)
    # Assert
    assert valid_markdown(result)


@given(title=st.text(), slug=st.text(), outcome=st.text(), wallet=st.text())
def test_arbitrary_unicode_preserves_exact_escaped_disclaimer(
    title: str, slug: str, outcome: str, wallet: str
) -> None:
    # Arrange
    # Act
    result = _alert(title, slug, wallet, outcome)
    # Assert
    assert result.endswith(
        "_Heuristic research signals are evidence for investigation, "
        "not proof of illegal activity or financial advice\\._"
    )
