"""Output and boundary regressions for the alert formatter."""

from dataclasses import replace

import pytest
from hypothesis import given
from hypothesis import strategies as st

from polymarket_insider_tracker.alerter.formatter import AlertFormatter, truncate_address
from tests.alerter.test_formatter_disclaimer import make_assessment


@pytest.mark.parametrize("address", ["abcdefghijkl", "abcdefghijklm"])
def test_address_at_truncation_boundary(address: str) -> None:
    # Arrange
    expected = f"{address[:6]}...{address[-4:]}"
    # Act
    result = truncate_address(address)
    # Assert
    assert result == expected


@given(address=st.text(min_size=12), chars=st.integers(min_value=1, max_value=4))
def test_truncated_address_retains_both_ends(address: str, chars: int) -> None:
    # Arrange
    expected = f"{address[:chars + 2]}...{address[-chars:]}"
    # Act
    result = truncate_address(address, chars)
    # Assert
    assert result == expected


@pytest.mark.parametrize(
    ("title", "slug", "expected"),
    [("Title", "slug", "Title"), ("", "slug", "slug"), ("", "", "Unknown Market")],
)
@pytest.mark.parametrize("surface", ["discord", "telegram", "plain"])
def test_market_title_fallbacks(title: str, slug: str, expected: str, surface: str) -> None:
    # Arrange
    assessment = make_assessment(event_title=title, market_slug=slug)
    # Act
    alert = AlertFormatter().format(assessment)
    rendered = {
        "discord": str(alert.discord_embed),
        "telegram": alert.telegram_markdown,
        "plain": alert.plain_text,
    }[surface]
    # Assert
    assert expected in rendered


def test_discord_embed_full_shape() -> None:
    # Arrange
    assessment = make_assessment()
    expected = {
        "title": "🚨 Suspicious Activity Detected",
        "color": 16776960,
        "fields": [
            {"name": "Wallet", "value": "`0x7a3c...f91d`", "inline": True},
            {
                "name": "Risk Score",
                "value": "0.45 (LOW); alert threshold unavailable",
                "inline": True,
            },
            {
                "name": "Market",
                "value": "[Will X happen?](https://polymarket.com/event/will-x-happen)",
                "inline": False,
            },
            {"name": "Trade", "value": "BUY Yes @ $0.650 | $3,250.00", "inline": False},
            {"name": "Size vs 24h volume", "value": "32.50% of $10,000", "inline": False},
            {"name": "Signals", "value": "Large Position, Niche Market", "inline": False},
            {"name": "Confidence", "value": "Size Anomaly: 75%", "inline": False},
        ],
        "footer": {
            "text": "Polymarket Insider Tracker | Heuristic research signals are evidence for investigation, not proof of illegal activity or financial advice."
        },
        "url": "https://polygonscan.com/address/0x7a3c9e2f0d4b8a61c5e7f3b2d9a0c4e8f1a2f91d",
    }
    # Act
    result = AlertFormatter().format(assessment).discord_embed
    # Assert
    assert result == expected


@pytest.mark.parametrize("surface", ["body", "telegram_markdown", "plain_text"])
def test_two_signals_are_separated(surface: str) -> None:
    # Arrange
    assessment = make_assessment()
    # Act
    result = getattr(AlertFormatter().format(assessment), surface)
    # Assert
    assert "Large Position, Niche Market" in result


@pytest.mark.parametrize(
    ("hours", "expected"),
    [(None, ""), (0.5, " (Age: 30m)"), (1.0, " (Age: 1h)"), (1.5, " (Age: 2h)")],
)
def test_wallet_age_boundaries(hours: float | None, expected: str) -> None:
    # Arrange
    assessment = make_assessment(include_fresh=True, age_hours=hours)
    # Act
    result = AlertFormatter().format(assessment).plain_text.splitlines()[3]
    # Assert
    assert result == f"Wallet: 0x7a3c...f91d{expected}"


def test_no_wallet_url_is_added_when_absent() -> None:
    # Arrange
    assessment = make_assessment(wallet_address="w" * 6001)
    # Act
    embed = AlertFormatter().format(assessment).discord_embed
    # Assert
    assert "url" not in embed


def test_market_field_without_link() -> None:
    # Arrange
    assessment = make_assessment(event_title="Title", market_slug="")
    # Act
    embed = AlertFormatter().format(assessment).discord_embed
    # Assert
    assert "'name': 'Market', 'value': 'Title', 'inline': False" in str(embed)


@pytest.mark.parametrize("surface", ["body", "plain_text", "telegram_markdown"])
def test_risk_level_is_rendered_in_each_text_surface(surface: str) -> None:
    # Arrange
    assessment = make_assessment()
    expected = r"0\.45 \(LOW\)" if surface == "telegram_markdown" else "0.45 (LOW)"
    # Act
    result = getattr(AlertFormatter().format(assessment), surface)
    # Assert
    assert expected in result


def test_telegram_header_and_trade_are_exact() -> None:
    # Arrange
    assessment = make_assessment()
    # Act
    lines = AlertFormatter().format(assessment).telegram_markdown.splitlines()
    # Assert
    assert (lines[0], lines[1], lines[5]) == (
        "🚨 *Suspicious Activity Detected*",
        "",
        r"*Trade:* BUY Yes @ \$0\.650 \| $3,250\.00",
    )


def test_plain_header_is_exact() -> None:
    # Arrange
    assessment = make_assessment()
    # Act
    lines = AlertFormatter().format(assessment).plain_text.splitlines()
    # Assert
    assert lines[:3] == ["SUSPICIOUS ACTIVITY DETECTED", "=" * 30, ""]


@pytest.mark.parametrize("surface", ["discord", "telegram", "plain"])
def test_unknown_market_label_is_exact(surface: str) -> None:
    # Arrange
    assessment = make_assessment(event_title="", market_slug="", include_size=False)
    # Act
    alert = AlertFormatter().format(assessment)
    rendered = {
        "discord": "'value': 'Unknown Market',",
        "telegram": "*Market:* Unknown Market\n",
        "plain": "Market: Unknown Market\n",
    }
    actual = {
        "discord": str(alert.discord_embed),
        "telegram": alert.telegram_markdown,
        "plain": alert.plain_text,
    }[surface]
    # Assert
    assert rendered[surface] in actual


def test_telegram_market_link_is_rendered_inline() -> None:
    # Arrange
    assessment = make_assessment()
    # Act
    lines = AlertFormatter().format(assessment).telegram_markdown.splitlines()
    # Assert
    assert lines[4] == "*Market:* [Will X happen?](https://polymarket.com/event/will-x-happen)"


def test_wallet_age_just_below_one_hour_uses_sixty_minutes() -> None:
    # Arrange
    assessment = make_assessment(include_fresh=True, age_hours=0.99)
    # Act
    line = AlertFormatter().format(assessment).plain_text.splitlines()[3]
    # Assert
    assert line == "Wallet: 0x7a3c...f91d (Age: 59m)"


@pytest.mark.parametrize("target", [4096, 4097])
def test_telegram_message_is_bounded_at_exact_limit(target: int) -> None:
    # Arrange
    from polymarket_insider_tracker.alerter._alert_limits import telegram_length

    base = make_assessment(outcome="", include_size=False)
    formatter = AlertFormatter()
    base_length = telegram_length(formatter.format(base).telegram_markdown)
    trade = replace(base.trade_event, outcome="x" * (target - base_length))
    assessment = replace(base, trade_event=trade)
    # Act
    length = telegram_length(formatter.format(assessment).telegram_markdown)
    # Assert
    assert length == 4096


@pytest.mark.parametrize(("kind", "limit"), [("discord", 6000), ("telegram", 4096)])
def test_overlong_wallet_link_is_omitted(kind: str, limit: int) -> None:
    # Arrange
    prefix = "https://polygonscan.com/address/"
    wallet = "w" * (limit + 1 - len(prefix))
    assessment = make_assessment(wallet_address=wallet, include_size=False)
    # Act
    alert = AlertFormatter().format(assessment)
    visible = str(alert.discord_embed) if kind == "discord" else alert.telegram_markdown
    # Assert
    assert prefix + wallet not in visible


def test_overlong_telegram_market_link_is_omitted() -> None:
    # Arrange
    prefix = "https://polymarket.com/event/"
    slug = "s" * (4097 - len(prefix))
    assessment = make_assessment(market_slug=slug, include_size=False)
    # Act
    message = AlertFormatter().format(assessment).telegram_markdown
    # Assert
    assert prefix + slug not in message


def test_discord_omits_overlong_market_link_without_shortening_title() -> None:
    # Arrange
    prefix = "https://polymarket.com/event/"
    slug = "s" * (1020 - len(prefix))
    title = "A" * 50
    assessment = make_assessment(event_title=title, market_slug=slug, include_size=False)
    # Act
    embed = AlertFormatter().format(assessment).discord_embed
    # Assert
    assert f"'value': '{title}'" in str(embed)
