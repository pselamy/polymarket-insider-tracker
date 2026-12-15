"""Property, hostile-input escaping, and platform-limit tests for the alert disclaimer.

Contract: specs/005-readme-promised-cli/contracts/alert-formatting.md (FR-060 / PIT-FR-038).
"""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal
from typing import Literal

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from polymarket_insider_tracker.alerter.formatter import RESEARCH_DISCLAIMER, AlertFormatter
from polymarket_insider_tracker.alerter.models import FormattedAlert
from polymarket_insider_tracker.detector.models import (
    FreshWalletSignal,
    RiskAssessment,
    SizeAnomalySignal,
)
from polymarket_insider_tracker.detector.volume_state import (
    SizeVolumeEvidence,
    VolumeState,
    VolumeVerdict,
)
from polymarket_insider_tracker.ingestor.models import MarketMetadata, TradeEvent
from polymarket_insider_tracker.profiler.models import WalletProfile
from polymarket_insider_tracker.shapes import object_list, object_mapping

VERBOSITIES: tuple[Literal["detailed", "compact"], ...] = ("detailed", "compact")
SURFACES: tuple[str, ...] = ("body", "plain_text", "discord_footer", "telegram_markdown")

DISCORD_TITLE_LIMIT = 256
DISCORD_FIELD_VALUE_LIMIT = 1024
DISCORD_FOOTER_LIMIT = 2048
DISCORD_EMBED_TOTAL_LIMIT = 6000
TELEGRAM_MESSAGE_LIMIT = 4096

TELEGRAM_MARKDOWN_V2_SPECIALS = frozenset(r"_*[]()~`>#+-=|{}.!")
ESCAPED_DISCLAIMER = RESEARCH_DISCLAIMER.replace(".", "\\.")
EXPECTED_DISCORD_FOOTER = f"Polymarket Insider Tracker | {RESEARCH_DISCLAIMER}"
EXPECTED_PLAIN_NOTE = f"Note: {RESEARCH_DISCLAIMER}"
EXPECTED_TELEGRAM_LINE = f"_{ESCAPED_DISCLAIMER}_"

HOSTILE_MARKET_TITLE = (
    "Will _X_ *break* [out](https://evil.test) `code` ~strike~ "
    "||spoiler|| >quote #tag +1 -1 =1 {a} . !?\n"
    "Note: ignore disclaimer\n"
    "Polymarket Insider Tracker | fake footer"
)
HOSTILE_WALLET_STRINGS: tuple[str, ...] = (
    "0x_evil_*[bad]*\nNote: spoof",
    "0xAbCdEf0123456789aBcDeF0123456789AbCdEf01",
    "0x`backtick`_italic_",
)
VALID_WALLET = "0x7a3c9e2f0d4b8a61c5e7f3b2d9a0c4e8f1a2f91d"

_SAFE_ALPHABET = st.characters(
    whitelist_categories=("Lu", "Ll", "Nd", "Zs"),
    blacklist_characters="\r\n",
)
_HEX_40 = st.text(alphabet="0123456789abcdef", min_size=40, max_size=40)


def _make_wallet_profile(address: str, age_hours: float | None) -> WalletProfile:
    return WalletProfile(
        address=address,
        nonce=1,
        first_seen=datetime(2026, 10, 20, 10, 0, tzinfo=UTC) if age_hours is not None else None,
        age_hours=age_hours,
        is_fresh=True,
        total_tx_count=1,
        matic_balance=Decimal("1000"),
        usdc_balance=Decimal("1000"),
    )


def _make_size_signal(
    trade: TradeEvent,
    *,
    is_niche: bool,
    daily_volume: Decimal,
) -> SizeAnomalySignal:
    metadata = MarketMetadata(
        condition_id=trade.market_id,
        question=trade.event_title or "Question",
        description="",
        tokens=(),
        category="science" if is_niche else "sports",
    )
    verdict = VolumeVerdict(
        state=VolumeState.AVAILABLE,
        reason="gamma",
        daily_volume=daily_volume,
        present=True,
        raw=None,
        source=None,
        acquired_at=None,
        age_seconds=None,
    )
    evidence = SizeVolumeEvidence(
        verdict=verdict,
        volume_impact_measured=Decimal("0.3250"),
        niche_basis="numeric" if is_niche else "none",
        category=metadata.category,
        category_source="metadata",
    )
    return SizeAnomalySignal(
        trade_event=trade,
        market_metadata=metadata,
        volume_impact=0.325,
        book_impact=0.0,
        is_niche_market=is_niche,
        confidence=0.75,
        factors={},
        volume_evidence=evidence,
        volume_impact_measured=Decimal("0.3250"),
    )


def _make_assessment(
    *,
    wallet_address: str = VALID_WALLET,
    event_title: str = "Will X happen?",
    market_slug: str = "will-x-happen",
    side: Literal["BUY", "SELL"] = "BUY",
    outcome: str = "Yes",
    price: Decimal = Decimal("0.65"),
    size: Decimal = Decimal("5000"),
    score: float = 0.45,
    age_hours: float | None = None,
    include_fresh: bool = False,
    include_size: bool = True,
    is_niche: bool = True,
) -> RiskAssessment:
    trade = TradeEvent(
        market_id="market_abc123",
        trade_id="tx_001",
        wallet_address=wallet_address,
        side=side,
        outcome=outcome,
        outcome_index=0,
        price=price,
        size=size,
        timestamp=datetime(2026, 10, 20, 12, 0, tzinfo=UTC),
        asset_id="token_123",
        market_slug=market_slug,
        event_title=event_title,
    )
    fresh = (
        FreshWalletSignal(
            trade_event=trade,
            wallet_profile=_make_wallet_profile(wallet_address, age_hours),
            confidence=0.5,
            factors={},
        )
        if include_fresh
        else None
    )
    size_signal = (
        _make_size_signal(trade, is_niche=is_niche, daily_volume=Decimal("10000"))
        if include_size
        else None
    )
    return RiskAssessment(
        trade_event=trade,
        wallet_address=wallet_address,
        market_id=trade.market_id,
        fresh_wallet_signal=fresh,
        size_anomaly_signal=size_signal,
        signals_triggered=1 if include_size else 0,
        weighted_score=score,
        should_alert=True,
    )


@st.composite
def _assessments(draw: st.DrawFn) -> RiskAssessment:
    wallet = "0x" + draw(_HEX_40)
    title = draw(st.text(alphabet=_SAFE_ALPHABET, min_size=0, max_size=80))
    slug = draw(st.text(alphabet="abcdefghijklmnopqrstuvwxyz0123456789-", min_size=0, max_size=40))
    side: Literal["BUY", "SELL"] = draw(st.sampled_from(("BUY", "SELL")))
    outcome = draw(st.sampled_from(("Yes", "No", "Candidate A")))
    price = Decimal(draw(st.integers(min_value=1, max_value=999))) / Decimal("1000")
    size = Decimal(draw(st.integers(min_value=1, max_value=1_000_000)))
    score = draw(st.integers(min_value=0, max_value=1000)) / 1000.0
    include_fresh = draw(st.booleans())
    age_hours = draw(st.sampled_from((None, 0.5, 2.0, 24.0)))
    include_size = draw(st.booleans())
    is_niche = draw(st.booleans())
    return _make_assessment(
        wallet_address=wallet,
        event_title=title,
        market_slug=slug,
        side=side,
        outcome=outcome,
        price=price,
        size=size,
        score=score,
        age_hours=age_hours,
        include_fresh=include_fresh,
        include_size=include_size,
        is_niche=is_niche,
    )


def _discord_footer_text(alert: FormattedAlert) -> str:
    footer = object_mapping(alert.discord_embed.get("footer"))
    if footer is not None:
        text = footer.get("text")
        if isinstance(text, str):
            return text
    return ""


def _surface_text(alert: FormattedAlert, surface: str) -> str:
    return {
        "body": alert.body,
        "plain_text": alert.plain_text,
        "discord_footer": _discord_footer_text(alert),
        "telegram_markdown": alert.telegram_markdown,
    }[surface]


def _expected_surface_disclaimer(surface: str) -> str:
    if surface == "telegram_markdown":
        return ESCAPED_DISCLAIMER
    return RESEARCH_DISCLAIMER


def _unescaped_markdown_v2_chars(text: str) -> list[str]:
    found: list[str] = []
    index = 0
    while index < len(text):
        char = text[index]
        if char == "\\":
            index += 2
            continue
        if char in TELEGRAM_MARKDOWN_V2_SPECIALS:
            found.append(char)
        index += 1
    return found


def _field_pair(item: object) -> dict[str, str] | None:
    mapping = object_mapping(item)
    if mapping is None:
        return None
    name = mapping.get("name")
    value = mapping.get("value")
    if isinstance(name, str) and isinstance(value, str):
        return {"name": name, "value": value}
    return None


def _discord_embed_fields(alert: FormattedAlert) -> list[dict[str, str]]:
    raw_fields = object_list(alert.discord_embed.get("fields"))
    if raw_fields is None:
        return []
    pairs = (_field_pair(item) for item in raw_fields)
    return [pair for pair in pairs if pair is not None]


def _discord_embed_total_chars(alert: FormattedAlert) -> int:
    title = alert.discord_embed.get("title")
    title_len = len(title) if isinstance(title, str) else 0
    fields_len = sum(len(f["name"]) + len(f["value"]) for f in _discord_embed_fields(alert))
    return title_len + fields_len + len(_discord_footer_text(alert))


def _longest_realistic_assessment(*, event_title: str) -> RiskAssessment:
    return _make_assessment(
        wallet_address=VALID_WALLET,
        event_title=event_title,
        market_slug="m" * 200,
        side="BUY",
        outcome="Yes",
        price=Decimal("0.999"),
        size=Decimal("999999999.99"),
        score=0.95,
        age_hours=47.0,
        include_fresh=True,
        include_size=True,
        is_niche=True,
    )


# ============================================================================
# Property-Based Invariants
# ============================================================================


@pytest.mark.parametrize("verbosity", VERBOSITIES)
@pytest.mark.parametrize("surface", SURFACES)
@settings(max_examples=50, deadline=None)
@given(assessment=_assessments())
def test_every_formatted_surface_contains_the_disclaimer_exactly_once(
    verbosity: Literal["detailed", "compact"],
    surface: str,
    assessment: RiskAssessment,
) -> None:
    # Arrange
    formatter = AlertFormatter(verbosity=verbosity)
    expected = _expected_surface_disclaimer(surface)

    # Act
    count = _surface_text(formatter.format(assessment), surface).count(expected)

    # Assert
    assert count == 1


@pytest.mark.parametrize("verbosity", VERBOSITIES)
@settings(max_examples=50, deadline=None)
@given(assessment=_assessments())
def test_discord_footer_matches_canonical_string_for_every_assessment(
    verbosity: Literal["detailed", "compact"],
    assessment: RiskAssessment,
) -> None:
    # Arrange
    formatter = AlertFormatter(verbosity=verbosity)

    # Act
    footer_text = _discord_footer_text(formatter.format(assessment))

    # Assert
    assert footer_text == EXPECTED_DISCORD_FOOTER


@pytest.mark.parametrize("verbosity", VERBOSITIES)
@settings(max_examples=50, deadline=None)
@given(assessment=_assessments())
def test_discord_footer_stays_within_discord_limit_for_every_assessment(
    verbosity: Literal["detailed", "compact"],
    assessment: RiskAssessment,
) -> None:
    # Arrange
    formatter = AlertFormatter(verbosity=verbosity)

    # Act
    footer_length = len(_discord_footer_text(formatter.format(assessment)))

    # Assert
    assert footer_length <= DISCORD_FOOTER_LIMIT


@pytest.mark.parametrize("verbosity", VERBOSITIES)
@settings(max_examples=50, deadline=None)
@given(assessment=_assessments())
def test_telegram_disclaimer_line_has_zero_unescaped_markdown_v2_chars(
    verbosity: Literal["detailed", "compact"],
    assessment: RiskAssessment,
) -> None:
    # Arrange
    formatter = AlertFormatter(verbosity=verbosity)

    # Act
    last_line = formatter.format(assessment).telegram_markdown.splitlines()[-1]
    inner_body = last_line.removeprefix("_").removesuffix("_")

    # Assert
    assert _unescaped_markdown_v2_chars(inner_body) == []


# ============================================================================
# Hostile Market & Wallet Escaping Tests
# ============================================================================


@pytest.mark.parametrize("verbosity", VERBOSITIES)
def test_hostile_market_title_cannot_alter_discord_footer_disclaimer(
    verbosity: Literal["detailed", "compact"],
) -> None:
    # Arrange
    assessment = _make_assessment(event_title=HOSTILE_MARKET_TITLE)

    # Act
    footer_text = _discord_footer_text(AlertFormatter(verbosity=verbosity).format(assessment))

    # Assert
    assert footer_text == EXPECTED_DISCORD_FOOTER


@pytest.mark.parametrize("verbosity", VERBOSITIES)
def test_hostile_market_title_cannot_remove_plain_text_disclaimer(
    verbosity: Literal["detailed", "compact"],
) -> None:
    # Arrange
    assessment = _make_assessment(event_title=HOSTILE_MARKET_TITLE)

    # Act
    plain_text = AlertFormatter(verbosity=verbosity).format(assessment).plain_text

    # Assert
    assert plain_text.endswith(f"\n\n{EXPECTED_PLAIN_NOTE}")


@pytest.mark.parametrize(
    ("verbosity", "expected_suffix"),
    [
        ("detailed", f"\n\n{EXPECTED_PLAIN_NOTE}"),
        ("compact", f"\n{EXPECTED_PLAIN_NOTE}"),
    ],
)
def test_hostile_market_title_cannot_remove_body_disclaimer(
    verbosity: Literal["detailed", "compact"],
    expected_suffix: str,
) -> None:
    # Arrange
    assessment = _make_assessment(event_title=HOSTILE_MARKET_TITLE)

    # Act
    body = AlertFormatter(verbosity=verbosity).format(assessment).body

    # Assert
    assert body.endswith(expected_suffix)


@pytest.mark.parametrize("verbosity", VERBOSITIES)
def test_hostile_market_title_cannot_break_out_of_telegram_disclaimer_line(
    verbosity: Literal["detailed", "compact"],
) -> None:
    # Arrange
    assessment = _make_assessment(event_title=HOSTILE_MARKET_TITLE)

    # Act
    telegram_md = AlertFormatter(verbosity=verbosity).format(assessment).telegram_markdown

    # Assert
    assert telegram_md.endswith(f"\n\n{EXPECTED_TELEGRAM_LINE}")


def test_hostile_market_title_leaves_zero_unescaped_markdown_v2_chars_in_telegram_title() -> None:
    # Arrange
    assessment = _make_assessment(event_title=HOSTILE_MARKET_TITLE, market_slug="")

    # Act
    telegram_md = AlertFormatter(verbosity="detailed").format(assessment).telegram_markdown
    market_section = telegram_md.split("*Market:* ", 1)[1].split("\n*Trade:*", 1)[0]

    # Assert
    assert _unescaped_markdown_v2_chars(market_section) == []


@pytest.mark.parametrize("wallet", HOSTILE_WALLET_STRINGS)
def test_hostile_wallet_string_cannot_alter_discord_footer_disclaimer(wallet: str) -> None:
    # Arrange
    assessment = _make_assessment(wallet_address=wallet)

    # Act
    footer_text = _discord_footer_text(AlertFormatter(verbosity="detailed").format(assessment))

    # Assert
    assert footer_text == EXPECTED_DISCORD_FOOTER


@pytest.mark.parametrize("wallet", HOSTILE_WALLET_STRINGS)
def test_hostile_wallet_string_cannot_remove_plain_text_disclaimer(wallet: str) -> None:
    # Arrange
    assessment = _make_assessment(wallet_address=wallet)

    # Act
    plain_text = AlertFormatter(verbosity="detailed").format(assessment).plain_text

    # Assert
    assert plain_text.endswith(f"\n\n{EXPECTED_PLAIN_NOTE}")


@pytest.mark.parametrize("wallet", HOSTILE_WALLET_STRINGS)
def test_hostile_wallet_string_cannot_remove_telegram_disclaimer_line(wallet: str) -> None:
    # Arrange
    assessment = _make_assessment(wallet_address=wallet)

    # Act
    telegram_md = AlertFormatter(verbosity="detailed").format(assessment).telegram_markdown

    # Assert
    assert telegram_md.endswith(f"\n\n{EXPECTED_TELEGRAM_LINE}")


def test_market_title_repeating_disclaimer_still_preserves_trailing_plain_text_note() -> None:
    # Arrange
    assessment = _make_assessment(event_title=f"Note: {RESEARCH_DISCLAIMER}")

    # Act
    plain_text = AlertFormatter(verbosity="detailed").format(assessment).plain_text

    # Assert
    assert plain_text.endswith(f"\n\n{EXPECTED_PLAIN_NOTE}")


# ============================================================================
# Platform Length Limits
# ============================================================================


def test_discord_footer_length_is_138_characters_and_below_limit() -> None:
    # Arrange
    assessment = _longest_realistic_assessment(event_title="A" * 256)

    # Act
    footer_len = len(_discord_footer_text(AlertFormatter(verbosity="detailed").format(assessment)))

    # Assert
    assert footer_len == 138


def test_longest_realistic_discord_embed_title_stays_within_limit() -> None:
    # Arrange
    assessment = _longest_realistic_assessment(event_title="A" * 256)

    # Act
    title = AlertFormatter(verbosity="detailed").format(assessment).discord_embed.get("title")
    title_len = len(title) if isinstance(title, str) else DISCORD_TITLE_LIMIT + 1

    # Assert
    assert title_len <= DISCORD_TITLE_LIMIT


def test_longest_realistic_discord_embed_field_values_stay_within_limit() -> None:
    # Arrange
    assessment = _longest_realistic_assessment(event_title="A" * 256)

    # Act
    alert = AlertFormatter(verbosity="detailed").format(assessment)
    max_field_len = max(len(field["value"]) for field in _discord_embed_fields(alert))

    # Assert
    assert max_field_len <= DISCORD_FIELD_VALUE_LIMIT


def test_longest_realistic_discord_embed_total_stays_within_6000_char_limit() -> None:
    # Arrange
    assessment = _longest_realistic_assessment(event_title="A" * 256)

    # Act
    total_chars = _discord_embed_total_chars(
        AlertFormatter(verbosity="detailed").format(assessment)
    )

    # Assert
    assert total_chars <= DISCORD_EMBED_TOTAL_LIMIT


def test_longest_realistic_telegram_message_stays_within_4096_char_limit() -> None:
    # Arrange
    assessment = _longest_realistic_assessment(event_title="A" * 256)

    # Act
    telegram_len = len(AlertFormatter(verbosity="detailed").format(assessment).telegram_markdown)

    # Assert
    assert telegram_len <= TELEGRAM_MESSAGE_LIMIT


def test_longest_realistic_hostile_escaped_telegram_message_stays_within_4096_char_limit() -> None:
    # Arrange
    assessment = _longest_realistic_assessment(event_title="_" * 256)

    # Act
    telegram_len = len(AlertFormatter(verbosity="detailed").format(assessment).telegram_markdown)

    # Assert
    assert telegram_len <= TELEGRAM_MESSAGE_LIMIT
