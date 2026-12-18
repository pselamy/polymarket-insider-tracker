"""Length and compatibility properties for both alert channels."""

import re
from dataclasses import replace
from datetime import UTC, datetime
from decimal import Decimal
from typing import cast

import pytest
from hypothesis import example, given, settings
from hypothesis import strategies as st

from polymarket_insider_tracker.alerter.formatter import (
    RESEARCH_DISCLAIMER,
    AlertFormatter,
    format_usdc,
    get_risk_level,
    get_triggered_signals,
    truncate_address,
)
from polymarket_insider_tracker.alerter.models import FormattedAlert
from polymarket_insider_tracker.detector.models import RiskAssessment
from polymarket_insider_tracker.ingestor.models import TradeEvent
from tests.alerter.test_telegram_escaping_321 import valid_markdown


@st.composite
def assessments(draw: st.DrawFn, *, long: bool = True) -> RiskAssessment:
    alphabet = st.one_of(st.characters(codec="utf-8"), st.sampled_from(["🚨", "😀", "🛰"]))
    text = st.text(alphabet=alphabet, max_size=100)
    if long:
        text = st.one_of(
            text, st.text(alphabet=alphabet, max_size=5).map(lambda value: value * 1300)
        )
    title, slug, outcome, wallet = draw(st.tuples(text, text, text, text))
    price = draw(st.decimals(min_value=0, max_value=1, places=3))
    size = draw(st.decimals(min_value=-999999999999999, max_value=999999999999999, places=0))
    score = draw(st.floats(min_value=0, max_value=1, allow_nan=False))
    trade = TradeEvent(
        market_id="m",
        trade_id="t",
        wallet_address=wallet,
        side="BUY",
        outcome=outcome,
        outcome_index=0,
        price=price,
        size=size,
        timestamp=datetime(2026, 1, 1, tzinfo=UTC),
        asset_id="a",
        event_title=title,
        market_slug=slug,
    )
    return RiskAssessment(
        trade_event=trade, wallet_address=wallet, market_id="m", weighted_score=score
    )


def parsed_length(message: str) -> int:
    links = re.sub(
        r"(\\.)|\[((?:\\.|[^]\\])*)\]\((?:\\.|[^)\\])*\)",
        lambda match: match.group(1) or match.group(2),
        message,
        flags=re.DOTALL,
    )
    visible = re.sub(r"\\(.)|[*_`]", lambda match: match.group(1) or "", links, flags=re.DOTALL)
    return len(visible.encode("utf-16-le")) // 2


def test_parsed_length_escaped_bracket_before_link() -> None:
    # Arrange
    message = r"\[\. [wallet](url)"
    # Act
    # Assert
    assert parsed_length(message) == 9  # "[. wallet"


def test_parsed_length_link_after_escaped_backslash() -> None:
    # Arrange
    message = r"\\[text](url)"
    # Act
    # Assert
    assert parsed_length(message) == 5  # "\text"


def test_parsed_length_astral_link_text() -> None:
    # Arrange
    message = "[A😀🛰](url)"
    # Act
    # Assert
    assert parsed_length(message) == 5  # A and two astral characters


class OriginalFormatter(AlertFormatter):
    def format(self, assessment: RiskAssessment) -> FormattedAlert:
        wallet = truncate_address(assessment.wallet_address)
        risk = get_risk_level(assessment.weighted_score)
        signals = get_triggered_signals(assessment)
        links = self._build_links(assessment)
        return FormattedAlert(
            title=f"🚨 Suspicious Activity Detected - {risk} Risk",
            body=self._build_body(assessment, wallet, risk, signals),
            discord_embed=self._build_discord_embed(assessment, wallet, risk, signals, links),
            telegram_markdown=self._build_telegram_markdown(
                assessment, wallet, risk, signals, links
            ),
            plain_text=self._build_plain_text(assessment, wallet, risk, signals, links),
            links=links,
        )


@pytest.mark.parametrize("verbosity", ["compact", "detailed"])
@given(assessment=assessments(long=False))
def test_fitting_output_matches_original(assessment: RiskAssessment, verbosity: str) -> None:
    # Arrange
    formatter = AlertFormatter("compact" if verbosity == "compact" else "detailed")
    expected = OriginalFormatter("compact" if verbosity == "compact" else "detailed").format(
        assessment
    )
    # Act
    alert = formatter.format(assessment)
    # Assert
    assert alert == expected


@settings(max_examples=100, deadline=None)
@given(assessment=assessments())
def test_telegram_stays_within_parsed_limit(assessment: RiskAssessment) -> None:
    # Arrange
    formatter = AlertFormatter()
    # Act
    message = formatter.format(assessment).telegram_markdown
    # Assert
    assert parsed_length(message) <= 4096


@settings(max_examples=100, deadline=None)
@given(assessment=assessments())
def test_telegram_markdown_remains_valid(assessment: RiskAssessment) -> None:
    # Arrange
    formatter = AlertFormatter()
    # Act
    message = formatter.format(assessment).telegram_markdown
    # Assert
    assert valid_markdown(message)


@settings(max_examples=100, deadline=None)
@given(assessment=assessments())
def test_telegram_keeps_disclaimer(assessment: RiskAssessment) -> None:
    # Arrange
    formatter = AlertFormatter()
    # Act
    message = formatter.format(assessment).telegram_markdown
    # Assert
    assert message.endswith(
        "_Heuristic research signals are evidence for investigation, "
        "not proof of illegal activity or financial advice\\._"
    )


@pytest.mark.parametrize("part", ["title", "footer", "value", "total"])
@settings(max_examples=100, deadline=None)
@given(assessment=assessments())
def test_discord_limits(assessment: RiskAssessment, part: str) -> None:
    # Arrange
    formatter = AlertFormatter()
    # Act
    embed = formatter.format(assessment).discord_embed
    fields = cast(list[dict[str, object]], embed["fields"])
    title = cast(str, embed["title"])
    footer = cast(dict[str, str], embed["footer"])["text"]
    values = [cast(str, field["value"]) for field in fields]
    names = [cast(str, field["name"]) for field in fields]
    # Assert
    lengths = {
        "title": len(title.encode("utf-16-le")) // 2 <= 256,
        "footer": len(footer.encode("utf-16-le")) // 2 <= 2048,
        "value": all(len(value.encode("utf-16-le")) // 2 <= 1024 for value in values),
        "total": sum(
            len(text.encode("utf-16-le")) // 2 for text in [title, footer, *values, *names]
        )
        <= 6000,
    }
    assert lengths[part]


def emoji_alert(assessment: RiskAssessment) -> FormattedAlert:
    trade = replace(assessment.trade_event, event_title="😀" * 4000, market_slug="market")
    return AlertFormatter().format(replace(assessment, trade_event=trade))


@given(assessment=assessments(long=False))
def test_emoji_title_is_shortened_to_fit(assessment: RiskAssessment) -> None:
    # Arrange and act
    alert = emoji_alert(assessment)
    market = cast(str, cast(list[dict[str, object]], alert.discord_embed["fields"])[2]["value"])
    # Assert
    assert "…" in market


@given(assessment=assessments(long=False))
def test_emoji_title_discord_market_fits(assessment: RiskAssessment) -> None:
    # Arrange and act
    alert = emoji_alert(assessment)
    market = cast(str, cast(list[dict[str, object]], alert.discord_embed["fields"])[2]["value"])
    # Assert
    assert len(market.encode("utf-16-le")) // 2 <= 1024


@given(assessment=assessments(long=False))
def test_emoji_title_telegram_markdown_is_valid(assessment: RiskAssessment) -> None:
    # Arrange and act
    message = emoji_alert(assessment).telegram_markdown
    # Assert
    assert valid_markdown(message)


@given(assessment=assessments(long=False))
def test_emoji_title_telegram_fits(assessment: RiskAssessment) -> None:
    # Arrange and act
    message = emoji_alert(assessment).telegram_markdown
    # Assert
    assert parsed_length(message) <= 4096


@given(assessment=assessments(long=False))
def test_emoji_title_telegram_has_ellipsis(assessment: RiskAssessment) -> None:
    # Arrange and act
    message = emoji_alert(assessment).telegram_markdown
    # Assert
    assert "…" in message


@settings(max_examples=500, deadline=None)
@example(title="😀" * 4000, outcome="[.00000000", wallet="", score=1.0, slug="market")
@given(
    title=st.sampled_from(["😀", "🛰", "[", ".", "\\", "😀["]).flatmap(
        lambda char: st.integers(1800, 4100).map(lambda count: char * count)
    ),
    outcome=st.sampled_from(["", "[.00000000", "😀" * 2000, "[" * 2000, "." * 2000]),
    wallet=st.sampled_from(["", "😀" * 5000, "[" * 5000, "0x1234"]),
    score=st.sampled_from([0.0, 1.0]),
    slug=st.sampled_from(["", "market", "😀" * 2000, "[" * 2000]),
)
def test_telegram_near_limit(
    title: str, outcome: str, wallet: str, score: float, slug: str
) -> None:
    # Arrange
    trade = TradeEvent(
        market_id="m",
        trade_id="t",
        wallet_address=wallet,
        side="BUY",
        outcome=outcome,
        outcome_index=0,
        price=Decimal("0"),
        size=Decimal("0"),
        timestamp=datetime(2026, 1, 1, tzinfo=UTC),
        asset_id="a",
        event_title=title,
        market_slug=slug,
    )
    assessment = RiskAssessment(
        trade_event=trade, wallet_address=wallet, market_id="m", weighted_score=score
    )
    # Act
    message = AlertFormatter().format(assessment).telegram_markdown
    # Assert
    assert parsed_length(message) <= 4096


@settings(max_examples=100, deadline=None)
@given(assessment=assessments())
def test_discord_footer_is_canonical(assessment: RiskAssessment) -> None:
    # Arrange
    formatter = AlertFormatter()
    # Act
    footer = formatter.format(assessment).discord_embed["footer"]
    # Assert
    assert footer == {"text": f"Polymarket Insider Tracker | {RESEARCH_DISCLAIMER}"}


@pytest.mark.parametrize("channel", ["discord", "telegram"])
@given(assessment=assessments(long=False))
def test_long_market_link_is_omitted_from_both_channels(
    assessment: RiskAssessment, channel: str
) -> None:
    # Arrange

    trade = replace(assessment.trade_event, event_title="Market", market_slug="x" * 5000)
    assessment = replace(assessment, trade_event=trade)
    # Act
    alert = AlertFormatter().format(assessment)
    # Assert
    output = str(alert.discord_embed) if channel == "discord" else alert.telegram_markdown
    assert "polymarket.com/event/" not in output


@pytest.mark.parametrize("check", ["original", "raw", "parsed"])
@settings(max_examples=10, deadline=None)
@given(assessment=assessments(long=False))
def test_telegram_counts_parsed_text_not_escape_characters(
    assessment: RiskAssessment, check: str
) -> None:
    # Arrange
    assessment = replace(
        assessment, trade_event=replace(assessment.trade_event, event_title="." * 3000)
    )
    formatter = AlertFormatter()
    expected = OriginalFormatter().format(assessment).telegram_markdown
    # Act
    message = formatter.format(assessment).telegram_markdown
    # Assert
    checks = {
        "original": message == expected,
        "raw": len(message) > 4096,
        "parsed": parsed_length(message) <= 4096,
    }
    assert checks[check]


@pytest.mark.parametrize("channel", ["discord", "telegram"])
@settings(max_examples=10, deadline=None)
@given(assessment=assessments(long=False))
def test_long_wallet_target_is_omitted(assessment: RiskAssessment, channel: str) -> None:
    # Arrange
    assessment = replace(assessment, wallet_address="x" * 7000)
    # Act
    alert = AlertFormatter().format(assessment)
    # Assert
    absent = {
        "discord": "url" not in alert.discord_embed,
        "telegram": "[View Wallet]" not in alert.telegram_markdown,
    }
    assert absent[channel]


@pytest.mark.parametrize("text", ["…", "BUY YES", "https://polymarket.com/event/market"])
@settings(max_examples=10, deadline=None)
@given(assessment=assessments(long=False))
def test_title_is_shortened_before_outcome_and_link_is_intact(
    assessment: RiskAssessment, text: str
) -> None:
    # Arrange
    trade = replace(
        assessment.trade_event, event_title="T" * 5000, market_slug="market", outcome="YES"
    )
    assessment = replace(assessment, trade_event=trade)
    # Act
    alert = AlertFormatter().format(assessment)
    # Assert
    assert text in alert.telegram_markdown


@pytest.mark.parametrize("kind", ["amount", "price", "score"])
@pytest.mark.parametrize("channel", ["discord", "telegram"])
@settings(max_examples=20, deadline=None)
@given(assessment=assessments(long=False))
def test_amount_price_and_score_survive_shortening(
    assessment: RiskAssessment, kind: str, channel: str
) -> None:
    # Arrange
    trade = replace(assessment.trade_event, event_title="T" * 5000, outcome="Y" * 5000)
    assessment = replace(assessment, trade_event=trade)
    # Act
    alert = AlertFormatter().format(assessment)
    discord = str(alert.discord_embed)
    telegram = alert.telegram_markdown.replace("\\.", ".").replace("\\-", "-")
    # Assert
    expected = {
        "amount": format_usdc(trade.notional_value),
        "price": f"{trade.price:.3f}",
        "score": f"{assessment.weighted_score:.2f}",
    }
    output = {"discord": discord, "telegram": telegram}
    assert expected[kind] in output[channel]
