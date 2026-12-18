"""Tests for alert message formatter."""

from dataclasses import replace
from datetime import UTC, datetime
from decimal import Decimal
from typing import Literal, TypeGuard, cast

import pytest

from polymarket_insider_tracker.alerter._volume_comparison import (
    format_discord_volume_field,
    format_volume_comparison_value,
)
from polymarket_insider_tracker.alerter.formatter import (
    COLOR_HIGH_RISK,
    COLOR_LOW_RISK,
    COLOR_MEDIUM_RISK,
    RESEARCH_DISCLAIMER,
    AlertFormatter,
    format_usdc,
    get_risk_color,
    get_risk_level,
    get_triggered_signals,
    truncate_address,
)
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
from polymarket_insider_tracker.ingestor.models import MarketMetadata, Token, TradeEvent
from polymarket_insider_tracker.profiler.models import WalletProfile
from polymarket_insider_tracker.shapes import object_mapping


def _is_field_list(value: object) -> TypeGuard[list[dict[str, str]]]:
    """Narrow the untyped embed ``fields`` payload to Discord's list of name/value mappings."""
    return isinstance(value, list)


def _embed_field(alert: FormattedAlert, name: str) -> dict[str, str] | None:
    """Return the named field of the Discord embed, narrowing the untyped embed payload."""
    fields = alert.discord_embed["fields"]
    assert _is_field_list(fields)
    return next((f for f in fields if f["name"] == name), None)


# ============================================================================
# Fixtures
# ============================================================================


@pytest.fixture
def sample_trade() -> TradeEvent:
    """Create a sample trade event."""
    return TradeEvent(
        market_id="market_abc123",
        trade_id="tx_001",
        wallet_address="0x1234567890abcdef1234567890abcdef12345678",
        side="BUY",
        outcome="Yes",
        outcome_index=0,
        price=Decimal("0.075"),
        size=Decimal("200000"),
        timestamp=datetime.now(UTC),
        asset_id="token_123",
        market_slug="will-x-happen",
        event_title="Will X happen by Y?",
    )


@pytest.fixture
def sample_wallet_profile() -> WalletProfile:
    """Create a sample wallet profile."""
    return WalletProfile(
        address="0x1234567890abcdef1234567890abcdef12345678",
        nonce=2,
        first_seen=datetime.now(UTC),
        age_hours=2.0,
        is_fresh=True,
        total_tx_count=2,
        matic_balance=Decimal("1000000000000000000"),
        usdc_balance=Decimal("1000000"),
    )


@pytest.fixture
def sample_metadata() -> MarketMetadata:
    """Create sample market metadata."""
    return MarketMetadata(
        condition_id="market_abc123",
        question="Will X happen by Y?",
        description="Test market description",
        tokens=(Token(token_id="token_123", outcome="Yes", price=Decimal("0.075")),),
        category="other",
    )


@pytest.fixture
def medium_risk_assessment(
    sample_trade: TradeEvent,
    fresh_wallet_signal: FreshWalletSignal,
) -> RiskAssessment:
    """Create a medium-risk assessment with one signal."""
    return RiskAssessment(
        trade_event=sample_trade,
        wallet_address=sample_trade.wallet_address,
        market_id=sample_trade.market_id,
        fresh_wallet_signal=fresh_wallet_signal,
        size_anomaly_signal=None,
        signals_triggered=1,
        weighted_score=0.55,
        should_alert=True,
    )


@pytest.fixture
def low_risk_assessment(sample_trade: TradeEvent) -> RiskAssessment:
    """Create a low-risk assessment with no signals."""
    return RiskAssessment(
        trade_event=sample_trade,
        wallet_address=sample_trade.wallet_address,
        market_id=sample_trade.market_id,
        fresh_wallet_signal=None,
        size_anomaly_signal=None,
        signals_triggered=0,
        weighted_score=0.25,
        should_alert=False,
    )


# ============================================================================
# Helper Function Tests
# ============================================================================


class TestTruncateAddress:
    """Tests for truncate_address helper."""

    def test_truncate_standard_address(self) -> None:
        """Test truncating a standard Ethereum address."""
        # Arrange
        address = "0x1234567890abcdef1234567890abcdef12345678"
        # Act
        result = truncate_address(address)
        # Assert
        assert result == "0x1234...5678"

    def test_truncate_with_custom_length(self) -> None:
        """Test truncating with custom character count."""
        # Arrange
        address = "0x1234567890abcdef1234567890abcdef12345678"
        # Act
        result = truncate_address(address, chars=6)
        # Assert
        assert result == "0x123456...345678"

    def test_short_address_not_truncated(self) -> None:
        """Test that short addresses are not truncated."""
        # Arrange
        address = "0x1234"
        # Act
        result = truncate_address(address)
        # Assert
        assert result == "0x1234"


class TestFormatUsdc:
    """Tests for format_usdc helper."""

    def test_format_whole_dollars(self) -> None:
        """Test formatting whole dollar amounts."""
        # Arrange
        # Act
        result = format_usdc(Decimal("15000"))
        # Assert
        assert result == "$15,000.00"

    def test_format_with_cents(self) -> None:
        """Test formatting with decimal places."""
        # Arrange
        # Act
        result = format_usdc(Decimal("1234.56"))
        # Assert
        assert result == "$1,234.56"

    def test_format_large_amount(self) -> None:
        """Test formatting large amounts."""
        # Arrange
        # Act
        result = format_usdc(Decimal("1000000"))
        # Assert
        assert result == "$1,000,000.00"


class TestGetRiskLevel:
    """Tests for get_risk_level helper."""

    def test_high_risk_check_1(self) -> None:
        """Test high risk threshold."""
        # Arrange
        # Act
        result = get_risk_level(0.85)
        # Assert
        assert result == "HIGH"

    def test_high_risk_check_2(self) -> None:
        """Test high risk threshold."""
        # Arrange
        # Act
        result = get_risk_level(0.70)
        # Assert
        assert result == "HIGH"

    def test_medium_risk_check_1(self) -> None:
        """Test medium risk threshold."""
        # Arrange
        # Act
        result = get_risk_level(0.65)
        # Assert
        assert result == "MEDIUM"

    def test_medium_risk_check_2(self) -> None:
        """Test medium risk threshold."""
        # Arrange
        # Act
        result = get_risk_level(0.50)
        # Assert
        assert result == "MEDIUM"

    def test_low_risk_check_1(self) -> None:
        """Test low risk threshold."""
        # Arrange
        # Act
        result = get_risk_level(0.40)
        # Assert
        assert result == "LOW"

    def test_low_risk_check_2(self) -> None:
        """Test low risk threshold."""
        # Arrange
        # Act
        result = get_risk_level(0.10)
        # Assert
        assert result == "LOW"


class TestGetRiskColor:
    """Tests for get_risk_color helper."""

    def test_high_risk_color_check_1(self) -> None:
        """Test high risk returns red color."""
        # Arrange
        # Act
        result = get_risk_color(0.85)
        # Assert
        assert result == COLOR_HIGH_RISK

    def test_high_risk_color_check_2(self) -> None:
        """Test high risk returns red color."""
        # Arrange
        # Act
        result = get_risk_color(0.70)
        # Assert
        assert result == COLOR_HIGH_RISK

    def test_medium_risk_color_check_1(self) -> None:
        """Test medium risk returns orange color."""
        # Arrange
        # Act
        result = get_risk_color(0.65)
        # Assert
        assert result == COLOR_MEDIUM_RISK

    def test_medium_risk_color_check_2(self) -> None:
        """Test medium risk returns orange color."""
        # Arrange
        # Act
        result = get_risk_color(0.50)
        # Assert
        assert result == COLOR_MEDIUM_RISK

    def test_low_risk_color(self) -> None:
        """Test low risk returns yellow color."""
        # Arrange
        # Act
        result = get_risk_color(0.40)
        # Assert
        assert result == COLOR_LOW_RISK


class TestGetTriggeredSignals:
    """Tests for get_triggered_signals helper."""

    def test_no_signals(self, low_risk_assessment: RiskAssessment) -> None:
        """Test assessment with no signals."""
        # Arrange
        # Act
        signals = get_triggered_signals(low_risk_assessment)
        # Assert
        assert signals == []

    def test_fresh_wallet_only(self, medium_risk_assessment: RiskAssessment) -> None:
        """G1: a wallet-only assessment lists no triggered signal (the group is non-scoring)."""
        # Arrange
        # Act
        result = get_triggered_signals(medium_risk_assessment)
        # Assert
        assert result == []

    def test_both_signals_check_1(self, high_risk_assessment: RiskAssessment) -> None:
        """Test assessment with both signals."""
        # Arrange
        # Act
        signals = get_triggered_signals(high_risk_assessment)
        # Assert
        assert "Fresh Wallet" not in signals

    def test_both_signals_check_2(self, high_risk_assessment: RiskAssessment) -> None:
        """Test assessment with both signals."""
        # Arrange
        # Act
        signals = get_triggered_signals(high_risk_assessment)
        # Assert
        assert "Large Position" in signals

    def test_both_signals_check_3(self, high_risk_assessment: RiskAssessment) -> None:
        """Test assessment with both signals."""
        # Arrange
        # Act
        signals = get_triggered_signals(high_risk_assessment)
        # Assert
        assert "Niche Market" in signals  # From size anomaly with is_niche_market=True


# ============================================================================
# AlertFormatter Tests
# ============================================================================


class TestAlertFormatterInit:
    """Tests for AlertFormatter initialization."""

    def test_default_verbosity(self) -> None:
        """Test default verbosity is detailed."""
        # Arrange
        # Act
        formatter = AlertFormatter()
        # Assert
        assert formatter.verbosity == "detailed"

    def test_compact_verbosity(self) -> None:
        """Test setting compact verbosity."""
        # Arrange
        # Act
        formatter = AlertFormatter(verbosity="compact")
        # Assert
        assert formatter.verbosity == "compact"


class TestAlertFormatterFormat:
    """Tests for AlertFormatter.format method."""

    def test_format_returns_formatted_alert(self, high_risk_assessment: RiskAssessment) -> None:
        """Test that format returns a FormattedAlert."""
        # Arrange
        formatter = AlertFormatter()
        # Act
        result = formatter.format(high_risk_assessment)
        # Assert
        assert isinstance(result, FormattedAlert)

    def test_format_includes_all_fields_check_1(self, high_risk_assessment: RiskAssessment) -> None:
        """Test that all fields are populated."""
        # Arrange
        formatter = AlertFormatter()
        # Act
        result = formatter.format(high_risk_assessment)

        # Assert
        assert result.title != ""

    def test_format_includes_all_fields_check_2(self, high_risk_assessment: RiskAssessment) -> None:
        """Test that all fields are populated."""
        # Arrange
        formatter = AlertFormatter()
        # Act
        result = formatter.format(high_risk_assessment)

        # Assert
        assert result.body != ""

    def test_format_includes_all_fields_check_3(self, high_risk_assessment: RiskAssessment) -> None:
        """Test that all fields are populated."""
        # Arrange
        formatter = AlertFormatter()
        # Act
        result = formatter.format(high_risk_assessment)

        # Assert
        assert result.discord_embed != {}

    def test_format_includes_all_fields_check_4(self, high_risk_assessment: RiskAssessment) -> None:
        """Test that all fields are populated."""
        # Arrange
        formatter = AlertFormatter()
        # Act
        result = formatter.format(high_risk_assessment)

        # Assert
        assert result.telegram_markdown != ""

    def test_format_includes_all_fields_check_5(self, high_risk_assessment: RiskAssessment) -> None:
        """Test that all fields are populated."""
        # Arrange
        formatter = AlertFormatter()
        # Act
        result = formatter.format(high_risk_assessment)

        # Assert
        assert result.plain_text != ""

    def test_format_includes_all_fields_check_6(self, high_risk_assessment: RiskAssessment) -> None:
        """Test that all fields are populated."""
        # Arrange
        formatter = AlertFormatter()
        # Act
        result = formatter.format(high_risk_assessment)

        # Assert
        assert result.links != {}

    def test_format_title_includes_risk_level(self, high_risk_assessment: RiskAssessment) -> None:
        """Test that title includes risk level."""
        # Arrange
        formatter = AlertFormatter()
        # Act
        result = formatter.format(high_risk_assessment)
        # Assert
        assert "HIGH" in result.title

    def test_format_includes_wallet_link_check_1(
        self, high_risk_assessment: RiskAssessment
    ) -> None:
        """Test that wallet explorer link is included."""
        # Arrange
        formatter = AlertFormatter()
        # Act
        result = formatter.format(high_risk_assessment)
        # Assert
        assert "wallet" in result.links

    def test_format_includes_wallet_link_check_2(
        self, high_risk_assessment: RiskAssessment
    ) -> None:
        """Test that wallet explorer link is included."""
        # Arrange
        formatter = AlertFormatter()
        # Act
        result = formatter.format(high_risk_assessment)
        # Assert
        assert "polygonscan.com" in result.links["wallet"]

    def test_format_includes_market_link_check_1(
        self, high_risk_assessment: RiskAssessment
    ) -> None:
        """Test that market link is included when slug available."""
        # Arrange
        formatter = AlertFormatter()
        # Act
        result = formatter.format(high_risk_assessment)
        # Assert
        assert "market" in result.links

    def test_format_includes_market_link_check_2(
        self, high_risk_assessment: RiskAssessment
    ) -> None:
        """Test that market link is included when slug available."""
        # Arrange
        formatter = AlertFormatter()
        # Act
        result = formatter.format(high_risk_assessment)
        # Assert
        assert "polymarket.com" in result.links["market"]


class TestDiscordEmbed:
    """Tests for Discord embed format."""

    def test_embed_has_required_fields_check_1(self, high_risk_assessment: RiskAssessment) -> None:
        """Test that embed has required Discord fields."""
        # Arrange
        formatter = AlertFormatter()
        result = formatter.format(high_risk_assessment)
        # Act
        embed = result.discord_embed

        # Assert
        assert "title" in embed

    def test_embed_has_required_fields_check_2(self, high_risk_assessment: RiskAssessment) -> None:
        """Test that embed has required Discord fields."""
        # Arrange
        formatter = AlertFormatter()
        result = formatter.format(high_risk_assessment)
        # Act
        embed = result.discord_embed

        # Assert
        assert "color" in embed

    def test_embed_has_required_fields_check_3(self, high_risk_assessment: RiskAssessment) -> None:
        """Test that embed has required Discord fields."""
        # Arrange
        formatter = AlertFormatter()
        result = formatter.format(high_risk_assessment)
        # Act
        embed = result.discord_embed

        # Assert
        assert "fields" in embed

    def test_embed_has_required_fields_check_4(self, high_risk_assessment: RiskAssessment) -> None:
        """Test that embed has required Discord fields."""
        # Arrange
        formatter = AlertFormatter()
        result = formatter.format(high_risk_assessment)
        # Act
        embed = result.discord_embed

        # Assert
        assert "footer" in embed

    def test_embed_color_reflects_risk(self, high_risk_assessment: RiskAssessment) -> None:
        """Test that embed color matches risk level."""
        # Arrange
        formatter = AlertFormatter()
        # Act
        result = formatter.format(high_risk_assessment)
        # Assert
        assert result.discord_embed["color"] == COLOR_HIGH_RISK

    def test_embed_includes_wallet_field_check_1(
        self, high_risk_assessment: RiskAssessment
    ) -> None:
        """Test that embed includes wallet field."""
        # Arrange
        formatter = AlertFormatter()
        result = formatter.format(high_risk_assessment)
        # Act
        wallet_field = _embed_field(result, "Wallet")
        # Assert
        assert wallet_field is not None

    def test_embed_includes_wallet_field_check_2(
        self, high_risk_assessment: RiskAssessment
    ) -> None:
        """Test that embed includes wallet field."""
        # Arrange
        formatter = AlertFormatter()
        result = formatter.format(high_risk_assessment)
        # Act
        wallet_field = _embed_field(result, "Wallet")
        # Assert
        assert "0x1234" in cast(dict[str, str], wallet_field)["value"]

    def test_embed_includes_wallet_age_check_1(self, high_risk_assessment: RiskAssessment) -> None:
        """Test that wallet age is shown when fresh wallet signal present."""
        # Arrange
        formatter = AlertFormatter()
        result = formatter.format(high_risk_assessment)
        # Act
        wallet_field = _embed_field(result, "Wallet")
        # Assert
        assert wallet_field is not None

    def test_embed_includes_wallet_age_check_2(self, high_risk_assessment: RiskAssessment) -> None:
        """Test that wallet age is shown when fresh wallet signal present."""
        # Arrange
        formatter = AlertFormatter()
        result = formatter.format(high_risk_assessment)
        # Act
        wallet_field = _embed_field(result, "Wallet")
        # Assert
        assert "Age:" in cast(dict[str, str], wallet_field)["value"]

    def test_embed_includes_trade_details_check_1(
        self, high_risk_assessment: RiskAssessment
    ) -> None:
        """Test that trade details are in embed."""
        # Arrange
        formatter = AlertFormatter()
        result = formatter.format(high_risk_assessment)
        # Act
        trade_field = _embed_field(result, "Trade")
        # Assert
        assert trade_field is not None

    def test_embed_includes_trade_details_check_2(
        self, high_risk_assessment: RiskAssessment
    ) -> None:
        """Test that trade details are in embed."""
        # Arrange
        formatter = AlertFormatter()
        result = formatter.format(high_risk_assessment)
        # Act
        trade_field = _embed_field(result, "Trade")
        # Assert
        assert "BUY" in cast(dict[str, str], trade_field)["value"]

    def test_embed_includes_trade_details_check_3(
        self, high_risk_assessment: RiskAssessment
    ) -> None:
        """Test that trade details are in embed."""
        # Arrange
        formatter = AlertFormatter()
        result = formatter.format(high_risk_assessment)
        # Act
        trade_field = _embed_field(result, "Trade")
        # Assert
        assert "Yes" in cast(dict[str, str], trade_field)["value"]

    def test_embed_includes_signals_field_check_1(
        self, high_risk_assessment: RiskAssessment
    ) -> None:
        """Test that signals are listed in embed."""
        # Arrange
        formatter = AlertFormatter()
        result = formatter.format(high_risk_assessment)
        # Act
        signals_field = _embed_field(result, "Signals")
        # Assert
        assert signals_field is not None

    def test_embed_includes_signals_field_check_2(
        self, high_risk_assessment: RiskAssessment
    ) -> None:
        """Test that signals are listed in embed."""
        # Arrange
        formatter = AlertFormatter()
        result = formatter.format(high_risk_assessment)
        # Act
        signals_field = _embed_field(result, "Signals")
        # Assert
        assert "Fresh Wallet" not in cast(dict[str, str], signals_field)["value"]

    def test_embed_includes_signals_field_check_3(
        self, high_risk_assessment: RiskAssessment
    ) -> None:
        """Test that signals are listed in embed."""
        # Arrange
        formatter = AlertFormatter()
        result = formatter.format(high_risk_assessment)
        # Act
        signals_field = _embed_field(result, "Signals")
        # Assert
        assert "Large Position" in cast(dict[str, str], signals_field)["value"]

    def test_detailed_embed_includes_confidence(self, high_risk_assessment: RiskAssessment) -> None:
        """Test that detailed mode includes confidence breakdown."""
        # Arrange
        formatter = AlertFormatter(verbosity="detailed")
        result = formatter.format(high_risk_assessment)
        # Act
        conf_field = _embed_field(result, "Confidence")
        # Assert
        assert conf_field is not None


class TestTelegramMarkdown:
    """Tests for Telegram markdown format."""

    def test_telegram_includes_header(self, high_risk_assessment: RiskAssessment) -> None:
        """Test that Telegram message has header."""
        # Arrange
        formatter = AlertFormatter()
        # Act
        result = formatter.format(high_risk_assessment)
        # Assert
        assert "*Suspicious Activity Detected*" in result.telegram_markdown

    def test_telegram_includes_wallet(self, high_risk_assessment: RiskAssessment) -> None:
        """Test that Telegram message includes wallet."""
        # Arrange
        formatter = AlertFormatter()
        # Act
        result = formatter.format(high_risk_assessment)
        # Assert
        assert "`0x1234...5678`" in result.telegram_markdown

    def test_telegram_includes_risk_score_check_1(
        self, high_risk_assessment: RiskAssessment
    ) -> None:
        """Test that Telegram message includes risk score, MarkdownV2-escaped."""
        # Arrange
        formatter = AlertFormatter()
        # Act
        result = formatter.format(high_risk_assessment)
        # MarkdownV2 requires `.` to be escaped, so 0.82 becomes 0\.82.
        # Assert
        assert "0\\.82" in result.telegram_markdown

    def test_telegram_includes_risk_score_check_2(
        self, high_risk_assessment: RiskAssessment
    ) -> None:
        """Test that Telegram message includes risk score, MarkdownV2-escaped."""
        # Arrange
        formatter = AlertFormatter()
        # Act
        result = formatter.format(high_risk_assessment)
        # MarkdownV2 requires `.` to be escaped, so 0.82 becomes 0\.82.
        # Assert
        assert "HIGH" in result.telegram_markdown

    @pytest.mark.parametrize("unescaped", ["0.82", "0.075", "15,000.00"])
    def test_telegram_leaves_no_unescaped_decimal(
        self, unescaped: str, high_risk_assessment: RiskAssessment
    ) -> None:
        """Telegram MarkdownV2 rejects an unescaped `.` in a dynamic numeric field."""
        # Arrange
        formatter = AlertFormatter()

        # Act
        md = formatter.format(high_risk_assessment).telegram_markdown

        # Assert
        assert unescaped not in md

    @pytest.mark.parametrize("escaped", ["0\\.82", "0\\.075", "15,000\\.00"])
    def test_telegram_escapes_each_decimal_point(
        self, escaped: str, high_risk_assessment: RiskAssessment
    ) -> None:
        """Each dynamic numeric field appears in its MarkdownV2-escaped form."""
        # Arrange
        formatter = AlertFormatter()

        # Act
        md = formatter.format(high_risk_assessment).telegram_markdown

        # Assert
        assert escaped in md

    def test_telegram_includes_links_check_1(self, high_risk_assessment: RiskAssessment) -> None:
        """Test that Telegram message includes links."""
        # Arrange
        formatter = AlertFormatter()
        # Act
        result = formatter.format(high_risk_assessment)
        # Assert
        assert "[View Wallet]" in result.telegram_markdown

    def test_telegram_includes_links_check_2(self, high_risk_assessment: RiskAssessment) -> None:
        """Test that Telegram message includes links."""
        # Arrange
        formatter = AlertFormatter()
        # Act
        result = formatter.format(high_risk_assessment)
        # Assert
        assert "[View Market]" in result.telegram_markdown


class TestPlainText:
    """Tests for plain text format."""

    def test_plain_text_header(self, high_risk_assessment: RiskAssessment) -> None:
        """Test plain text has header."""
        # Arrange
        formatter = AlertFormatter()
        # Act
        result = formatter.format(high_risk_assessment)
        # Assert
        assert "SUSPICIOUS ACTIVITY DETECTED" in result.plain_text

    def test_plain_text_wallet_check_1(self, high_risk_assessment: RiskAssessment) -> None:
        """Test plain text includes wallet."""
        # Arrange
        formatter = AlertFormatter()
        # Act
        result = formatter.format(high_risk_assessment)
        # Assert
        assert "Wallet:" in result.plain_text

    def test_plain_text_wallet_check_2(self, high_risk_assessment: RiskAssessment) -> None:
        """Test plain text includes wallet."""
        # Arrange
        formatter = AlertFormatter()
        # Act
        result = formatter.format(high_risk_assessment)
        # Assert
        assert "0x1234...5678" in result.plain_text

    def test_plain_text_trade_check_1(self, high_risk_assessment: RiskAssessment) -> None:
        """Test plain text includes trade details."""
        # Arrange
        formatter = AlertFormatter()
        # Act
        result = formatter.format(high_risk_assessment)
        # Assert
        assert "Trade:" in result.plain_text

    def test_plain_text_trade_check_2(self, high_risk_assessment: RiskAssessment) -> None:
        """Test plain text includes trade details."""
        # Arrange
        formatter = AlertFormatter()
        # Act
        result = formatter.format(high_risk_assessment)
        # Assert
        assert "BUY" in result.plain_text

    def test_plain_text_signals_check_1(self, high_risk_assessment: RiskAssessment) -> None:
        """Test plain text includes signals."""
        # Arrange
        formatter = AlertFormatter()
        # Act
        result = formatter.format(high_risk_assessment)
        # Assert
        assert "Signals:" in result.plain_text

    def test_plain_text_signals_check_2(self, high_risk_assessment: RiskAssessment) -> None:
        """Test plain text includes signals."""
        # Arrange
        formatter = AlertFormatter()
        # Act
        result = formatter.format(high_risk_assessment)
        # Assert
        assert "Fresh Wallet" not in result.plain_text

    def test_plain_text_signals_check_3(self, high_risk_assessment: RiskAssessment) -> None:
        """Test plain text includes signals."""
        # Arrange
        formatter = AlertFormatter()
        # Act
        result = formatter.format(high_risk_assessment)
        # Assert
        assert "Large Position" in result.plain_text


class TestCompactVerbosity:
    """Tests for compact verbosity mode."""

    def test_compact_body_is_shorter(self, high_risk_assessment: RiskAssessment) -> None:
        """Test that compact mode produces shorter body."""
        # Arrange
        detailed_formatter = AlertFormatter(verbosity="detailed")
        compact_formatter = AlertFormatter(verbosity="compact")

        detailed_result = detailed_formatter.format(high_risk_assessment)
        # Act
        compact_result = compact_formatter.format(high_risk_assessment)

        # Assert
        assert len(compact_result.body) < len(detailed_result.body)

    def test_compact_body_includes_essential_info_check_1(
        self, high_risk_assessment: RiskAssessment
    ) -> None:
        """Test that compact mode still has essential info."""
        # Arrange
        formatter = AlertFormatter(verbosity="compact")
        # Act
        result = formatter.format(high_risk_assessment)

        # Assert
        assert "0x1234...5678" in result.body

    def test_compact_body_includes_essential_info_check_2(
        self, high_risk_assessment: RiskAssessment
    ) -> None:
        """Test that compact mode still has essential info."""
        # Arrange
        formatter = AlertFormatter(verbosity="compact")
        # Act
        result = formatter.format(high_risk_assessment)

        # Assert
        assert "0.82" in result.body

    def test_compact_body_includes_essential_info_check_3(
        self, high_risk_assessment: RiskAssessment
    ) -> None:
        """Test that compact mode still has essential info."""
        # Arrange
        formatter = AlertFormatter(verbosity="compact")
        # Act
        result = formatter.format(high_risk_assessment)

        # Assert
        assert "HIGH" in result.body


class TestEdgeCases:
    """Tests for edge cases and special scenarios."""

    def test_no_market_slug_check_1(self, sample_trade: TradeEvent) -> None:
        """Test formatting when market slug is empty."""
        # Arrange
        trade = replace(sample_trade, market_slug="", event_title="")
        assessment = RiskAssessment(
            trade_event=trade,
            wallet_address=trade.wallet_address,
            market_id=trade.market_id,
            fresh_wallet_signal=None,
            size_anomaly_signal=None,
            signals_triggered=0,
            weighted_score=0.5,
            should_alert=False,
        )

        formatter = AlertFormatter()
        # Act
        result = formatter.format(assessment)

        # Should not have market link
        # Assert
        assert "market" not in result.links
        # Should have fallback text

    def test_no_market_slug_check_2(self, sample_trade: TradeEvent) -> None:
        """Test formatting when market slug is empty."""
        # Arrange
        trade = replace(sample_trade, market_slug="", event_title="")
        assessment = RiskAssessment(
            trade_event=trade,
            wallet_address=trade.wallet_address,
            market_id=trade.market_id,
            fresh_wallet_signal=None,
            size_anomaly_signal=None,
            signals_triggered=0,
            weighted_score=0.5,
            should_alert=False,
        )

        formatter = AlertFormatter()
        # Act
        result = formatter.format(assessment)

        # Should not have market link
        # Should have fallback text
        # Assert
        assert "Unknown Market" in result.plain_text

    def test_very_short_wallet_age(
        self,
        sample_trade: TradeEvent,
        sample_wallet_profile: WalletProfile,
    ) -> None:
        """Test formatting with wallet age less than 1 hour."""
        # Arrange
        profile = WalletProfile(
            address=sample_wallet_profile.address,
            nonce=sample_wallet_profile.nonce,
            first_seen=datetime.now(UTC),
            age_hours=0.5,  # 30 minutes
            is_fresh=True,
            total_tx_count=1,
            matic_balance=sample_wallet_profile.matic_balance,
            usdc_balance=sample_wallet_profile.usdc_balance,
        )
        signal = FreshWalletSignal(
            trade_event=sample_trade,
            wallet_profile=profile,
            confidence=0.9,
            factors={},
        )
        assessment = RiskAssessment(
            trade_event=sample_trade,
            wallet_address=sample_trade.wallet_address,
            market_id=sample_trade.market_id,
            fresh_wallet_signal=signal,
            size_anomaly_signal=None,
            signals_triggered=1,
            weighted_score=0.75,
            should_alert=True,
        )

        formatter = AlertFormatter()
        # Act
        result = formatter.format(assessment)

        # Should show age in minutes
        # Assert
        assert "30m" in result.plain_text or "Age: 30m" in result.plain_text

    def test_size_anomaly_without_niche_check_1(
        self,
        sample_trade: TradeEvent,
        sample_metadata: MarketMetadata,
    ) -> None:
        """Test size anomaly signal without niche market flag."""
        # Arrange
        signal = SizeAnomalySignal(
            trade_event=sample_trade,
            market_metadata=sample_metadata,
            volume_impact=0.10,
            book_impact=0.15,
            is_niche_market=False,  # Not niche
            confidence=0.7,
            factors={},
        )
        assessment = RiskAssessment(
            trade_event=sample_trade,
            wallet_address=sample_trade.wallet_address,
            market_id=sample_trade.market_id,
            fresh_wallet_signal=None,
            size_anomaly_signal=signal,
            signals_triggered=1,
            weighted_score=0.6,
            should_alert=True,
        )

        # Act
        signals = get_triggered_signals(assessment)
        # Assert
        assert "Large Position" in signals

    def test_size_anomaly_without_niche_check_2(
        self,
        sample_trade: TradeEvent,
        sample_metadata: MarketMetadata,
    ) -> None:
        """Test size anomaly signal without niche market flag."""
        # Arrange
        signal = SizeAnomalySignal(
            trade_event=sample_trade,
            market_metadata=sample_metadata,
            volume_impact=0.10,
            book_impact=0.15,
            is_niche_market=False,  # Not niche
            confidence=0.7,
            factors={},
        )
        assessment = RiskAssessment(
            trade_event=sample_trade,
            wallet_address=sample_trade.wallet_address,
            market_id=sample_trade.market_id,
            fresh_wallet_signal=None,
            size_anomaly_signal=signal,
            signals_triggered=1,
            weighted_score=0.6,
            should_alert=True,
        )

        # Act
        signals = get_triggered_signals(assessment)
        # Assert
        assert "Niche Market" not in signals


class TestWalletAgeSuffix:
    """The wallet age suffix is shared by every body and escaped only for Telegram."""

    def test_plain_text_shows_whole_hours(self, high_risk_assessment: RiskAssessment) -> None:
        # Arrange
        # Act
        result = AlertFormatter().format(high_risk_assessment)
        # Assert
        assert "Wallet: 0x1234...5678 (Age: 2h)" in result.plain_text

    def test_telegram_escapes_the_age_parentheses_check_1(
        self, high_risk_assessment: RiskAssessment
    ) -> None:
        # Arrange
        # Act
        markdown = AlertFormatter().format(high_risk_assessment).telegram_markdown
        # Assert
        assert "`0x1234...5678` \\(Age: 2h\\)" in markdown

    def test_telegram_escapes_the_age_parentheses_check_2(
        self, high_risk_assessment: RiskAssessment
    ) -> None:
        # Arrange
        # Act
        markdown = AlertFormatter().format(high_risk_assessment).telegram_markdown
        # Assert
        assert "(Age: 2h)" not in markdown

    def test_no_age_without_a_fresh_wallet_signal_check_1(
        self, low_risk_assessment: RiskAssessment
    ) -> None:
        # Arrange
        # Act
        result = AlertFormatter().format(low_risk_assessment)
        # Assert
        assert "Age:" not in result.plain_text

    def test_no_age_without_a_fresh_wallet_signal_check_2(
        self, low_risk_assessment: RiskAssessment
    ) -> None:
        # Arrange
        # Act
        result = AlertFormatter().format(low_risk_assessment)
        # Assert
        assert "Age:" not in result.telegram_markdown

    def test_no_age_without_a_fresh_wallet_signal_check_3(
        self, low_risk_assessment: RiskAssessment
    ) -> None:
        # Arrange
        # Act
        result = AlertFormatter().format(low_risk_assessment)
        # Assert
        assert "Age:" not in str(result.discord_embed)

    def test_no_age_when_the_profile_age_is_unknown_check_1(self, sample_trade: TradeEvent) -> None:
        # Arrange
        profile = WalletProfile(
            address=sample_trade.wallet_address,
            nonce=0,
            first_seen=None,
            age_hours=None,
            is_fresh=True,
            total_tx_count=0,
            matic_balance=Decimal(0),
            usdc_balance=Decimal(0),
        )
        signal = FreshWalletSignal(
            trade_event=sample_trade, wallet_profile=profile, confidence=0.5, factors={}
        )
        assessment = RiskAssessment(
            trade_event=sample_trade,
            wallet_address=sample_trade.wallet_address,
            market_id=sample_trade.market_id,
            fresh_wallet_signal=signal,
            size_anomaly_signal=None,
            signals_triggered=1,
            weighted_score=0.5,
            should_alert=True,
        )

        # Act
        result = AlertFormatter().format(assessment)

        # Assert
        assert "Wallet: 0x1234...5678\n" in result.plain_text

    def test_no_age_when_the_profile_age_is_unknown_check_2(self, sample_trade: TradeEvent) -> None:
        # Arrange
        profile = WalletProfile(
            address=sample_trade.wallet_address,
            nonce=0,
            first_seen=None,
            age_hours=None,
            is_fresh=True,
            total_tx_count=0,
            matic_balance=Decimal(0),
            usdc_balance=Decimal(0),
        )
        signal = FreshWalletSignal(
            trade_event=sample_trade, wallet_profile=profile, confidence=0.5, factors={}
        )
        assessment = RiskAssessment(
            trade_event=sample_trade,
            wallet_address=sample_trade.wallet_address,
            market_id=sample_trade.market_id,
            fresh_wallet_signal=signal,
            size_anomaly_signal=None,
            signals_triggered=1,
            weighted_score=0.5,
            should_alert=True,
        )

        # Act
        result = AlertFormatter().format(assessment)

        # Assert
        assert "`0x1234...5678`\n" in result.telegram_markdown


class TestLinkSection:
    """Links always sit in their own block, separated from the body and disclaimer by blank lines."""

    def test_plain_text_links_follow_a_blank_line(
        self, high_risk_assessment: RiskAssessment
    ) -> None:
        # Arrange
        # Act
        plain = AlertFormatter().format(high_risk_assessment).plain_text
        # Assert
        assert plain.endswith(
            "\n\nWallet: https://polygonscan.com/address/"
            "0x1234567890abcdef1234567890abcdef12345678\n"
            "Market: https://polymarket.com/event/will-x-happen\n\n"
            f"Note: {RESEARCH_DISCLAIMER}"
        )

    def test_telegram_links_follow_a_blank_line(self, high_risk_assessment: RiskAssessment) -> None:
        # Arrange
        markdown = AlertFormatter().format(high_risk_assessment).telegram_markdown
        # Act
        escaped_disclaimer = RESEARCH_DISCLAIMER.replace(".", "\\.")
        # Assert
        assert markdown.endswith(
            "\n\n[View Wallet](https://polygonscan.com/address/"
            "0x1234567890abcdef1234567890abcdef12345678)\n"
            "[View Market](https://polymarket.com/event/will-x-happen)\n\n"
            f"_{escaped_disclaimer}_"
        )

    def test_market_link_is_omitted_without_a_slug_check_1(self, sample_trade: TradeEvent) -> None:
        # Arrange
        trade = replace(sample_trade, market_slug="", event_title="Title only")
        assessment = RiskAssessment(
            trade_event=trade,
            wallet_address=trade.wallet_address,
            market_id=trade.market_id,
            fresh_wallet_signal=None,
            size_anomaly_signal=None,
            signals_triggered=0,
            weighted_score=0.25,
            should_alert=False,
        )

        # Act
        result = AlertFormatter().format(assessment)

        # Assert
        assert result.plain_text.endswith(
            "\n\nWallet: https://polygonscan.com/address/"
            + trade.wallet_address
            + f"\n\nNote: {RESEARCH_DISCLAIMER}"
        )

    def test_market_link_is_omitted_without_a_slug_check_2(self, sample_trade: TradeEvent) -> None:
        # Arrange
        trade = replace(sample_trade, market_slug="", event_title="Title only")
        assessment = RiskAssessment(
            trade_event=trade,
            wallet_address=trade.wallet_address,
            market_id=trade.market_id,
            fresh_wallet_signal=None,
            size_anomaly_signal=None,
            signals_triggered=0,
            weighted_score=0.25,
            should_alert=False,
        )

        # Act
        result = AlertFormatter().format(assessment)

        # Assert
        assert "[View Market]" not in result.telegram_markdown

    def test_market_link_is_omitted_without_a_slug_check_3(self, sample_trade: TradeEvent) -> None:
        # Arrange
        trade = replace(sample_trade, market_slug="", event_title="Title only")
        assessment = RiskAssessment(
            trade_event=trade,
            wallet_address=trade.wallet_address,
            market_id=trade.market_id,
            fresh_wallet_signal=None,
            size_anomaly_signal=None,
            signals_triggered=0,
            weighted_score=0.25,
            should_alert=False,
        )

        # Act
        result = AlertFormatter().format(assessment)

        # Assert
        assert "*Market:* Title only" in result.telegram_markdown


def _measured_signal(
    trade: TradeEvent,
    metadata: MarketMetadata,
    *,
    verdict: VolumeVerdict | None,
    impact: Decimal | None,
    market_daily: Decimal | None = None,
    weighted: float = 0.8,
) -> RiskAssessment:
    evidence = (
        None
        if verdict is None
        else SizeVolumeEvidence(
            verdict=verdict,
            volume_impact_measured=impact,
            niche_basis="numeric" if verdict.state is VolumeState.AVAILABLE else "none",
            category="science",
            category_source="metadata",
        )
    )
    signal = SizeAnomalySignal(
        trade_event=trade,
        market_metadata=metadata,
        volume_impact=0.1083 if impact is not None else 0.0,
        book_impact=0.0,
        is_niche_market=verdict is None or verdict.state is not VolumeState.AVAILABLE,
        confidence=0.8,
        factors={},
        volume_evidence=evidence,
        volume_impact_measured=impact,
    )
    return RiskAssessment(
        trade_event=trade,
        wallet_address=trade.wallet_address,
        market_id=trade.market_id,
        fresh_wallet_signal=None,
        size_anomaly_signal=signal,
        signals_triggered=1,
        weighted_score=weighted,
        should_alert=True,
        market_daily_volume=market_daily,
    )


def _available_verdict(daily: Decimal) -> VolumeVerdict:
    return VolumeVerdict(
        state=VolumeState.AVAILABLE,
        reason="ok",
        daily_volume=daily,
        present=True,
        raw=None,
        source=None,
        acquired_at=None,
        age_seconds=None,
    )


def _text_of(result: FormattedAlert, channel: str) -> str:
    return {
        "body": result.body,
        "plain_text": result.plain_text,
        "telegram_markdown": result.telegram_markdown,
    }[channel]


def _field_value(result: FormattedAlert) -> object:
    field = _embed_field(result, "Size vs 24h volume")
    return None if field is None else field["value"]


TEXT_CHANNELS = ("body", "plain_text", "telegram_markdown")


class TestSizeVs24hVolumeLine:
    """Tests for the detailed 'Size vs 24h volume' alert line."""

    @pytest.mark.parametrize(
        ("channel", "expected"),
        [
            ("body", "Size vs 24h volume: 10.83% of $30,000"),
            ("plain_text", "Size vs 24h volume: 10.83% of $30,000"),
            ("telegram_markdown", "*Size vs 24h volume:* 10\\.83% of $30,000"),
        ],
        ids=TEXT_CHANNELS,
    )
    def test_measured_volume_line_is_shown_in_detailed_mode(
        self, channel: str, expected: str, sample_trade: TradeEvent, sample_metadata: MarketMetadata
    ) -> None:
        # Arrange
        assessment = _measured_signal(
            sample_trade,
            sample_metadata,
            verdict=_available_verdict(Decimal("30000")),
            impact=Decimal("0.1083"),
        )

        # Act
        result = AlertFormatter(verbosity="detailed").format(assessment)

        # Assert
        assert expected in _text_of(result, channel)

    def test_measured_volume_field_is_shown_in_the_discord_embed(
        self, sample_trade: TradeEvent, sample_metadata: MarketMetadata
    ) -> None:
        # Arrange
        assessment = _measured_signal(
            sample_trade,
            sample_metadata,
            verdict=_available_verdict(Decimal("30000")),
            impact=Decimal("0.1083"),
        )

        # Act
        result = AlertFormatter(verbosity="detailed").format(assessment)

        # Assert
        assert _field_value(result) == "10.83% of $30,000"

    @pytest.mark.parametrize(
        ("channel", "expected"),
        [
            ("body", "Size vs 24h volume: unavailable (stale)"),
            ("plain_text", "Size vs 24h volume: unavailable (stale)"),
            ("telegram_markdown", "*Size vs 24h volume:* unavailable \\(stale\\)"),
        ],
        ids=TEXT_CHANNELS,
    )
    def test_stale_volume_line_is_shown_in_detailed_mode(
        self, channel: str, expected: str, sample_trade: TradeEvent, sample_metadata: MarketMetadata
    ) -> None:
        # Arrange
        stale = VolumeVerdict(
            state=VolumeState.STALE,
            reason="stale",
            daily_volume=None,
            present=False,
            raw=None,
            source=None,
            acquired_at=None,
            age_seconds=None,
        )
        assessment = _measured_signal(
            sample_trade, sample_metadata, verdict=stale, impact=None, weighted=0.5
        )

        # Act
        result = AlertFormatter(verbosity="detailed").format(assessment)

        # Assert
        assert expected in _text_of(result, channel)

    def test_stale_volume_field_is_shown_in_the_discord_embed(
        self, sample_trade: TradeEvent, sample_metadata: MarketMetadata
    ) -> None:
        # Arrange
        stale = VolumeVerdict(
            state=VolumeState.STALE,
            reason="stale",
            daily_volume=None,
            present=False,
            raw=None,
            source=None,
            acquired_at=None,
            age_seconds=None,
        )
        assessment = _measured_signal(
            sample_trade, sample_metadata, verdict=stale, impact=None, weighted=0.5
        )

        # Act
        result = AlertFormatter(verbosity="detailed").format(assessment)

        # Assert
        assert _field_value(result) == "unavailable (stale)"

    @pytest.mark.parametrize(
        ("channel", "expected"),
        [
            ("body", "Size vs 24h volume: unavailable (unavailable)"),
            ("plain_text", "Size vs 24h volume: unavailable (unavailable)"),
            (
                "telegram_markdown",
                "*Size vs 24h volume:* unavailable \\(unavailable\\)",
            ),
        ],
        ids=TEXT_CHANNELS,
    )
    def test_unmeasured_volume_without_evidence_is_shown_in_detailed_mode(
        self, channel: str, expected: str, sample_trade: TradeEvent, sample_metadata: MarketMetadata
    ) -> None:
        # Arrange
        assessment = _measured_signal(
            sample_trade, sample_metadata, verdict=None, impact=None, weighted=0.5
        )

        # Act
        result = AlertFormatter(verbosity="detailed").format(assessment)

        # Assert
        assert expected in _text_of(result, channel)

    def test_unmeasured_volume_without_evidence_is_shown_in_the_discord_embed(
        self, sample_trade: TradeEvent, sample_metadata: MarketMetadata
    ) -> None:
        # Arrange
        assessment = _measured_signal(
            sample_trade, sample_metadata, verdict=None, impact=None, weighted=0.5
        )

        # Act
        result = AlertFormatter(verbosity="detailed").format(assessment)

        # Assert
        assert _field_value(result) == "unavailable (unavailable)"

    @pytest.mark.parametrize("channel", TEXT_CHANNELS)
    def test_compact_mode_omits_the_volume_comparison_line(
        self, channel: str, sample_trade: TradeEvent, sample_metadata: MarketMetadata
    ) -> None:
        # Arrange
        assessment = _measured_signal(
            sample_trade,
            sample_metadata,
            verdict=None,
            impact=Decimal("0.1083"),
        )

        # Act
        result = AlertFormatter(verbosity="compact").format(assessment)

        # Assert
        assert "Size vs 24h volume" not in _text_of(result, channel)

    def test_compact_mode_omits_the_discord_volume_field(
        self, sample_trade: TradeEvent, sample_metadata: MarketMetadata
    ) -> None:
        # Arrange
        assessment = _measured_signal(
            sample_trade, sample_metadata, verdict=None, impact=Decimal("0.1083")
        )

        # Act
        result = AlertFormatter(verbosity="compact").format(assessment)

        # Assert
        assert _field_value(result) is None

    @pytest.mark.parametrize("channel", TEXT_CHANNELS)
    def test_no_size_signal_omits_the_volume_comparison_line(
        self, channel: str, sample_trade: TradeEvent
    ) -> None:
        # Arrange
        assessment = RiskAssessment(
            trade_event=sample_trade,
            wallet_address=sample_trade.wallet_address,
            market_id=sample_trade.market_id,
            fresh_wallet_signal=None,
            size_anomaly_signal=None,
            signals_triggered=0,
            weighted_score=0.2,
            should_alert=False,
        )

        # Act
        result = AlertFormatter(verbosity="detailed").format(assessment)

        # Assert
        assert "Size vs 24h volume" not in _text_of(result, channel)

    def test_no_size_signal_omits_the_discord_volume_field(self, sample_trade: TradeEvent) -> None:
        # Arrange
        assessment = RiskAssessment(
            trade_event=sample_trade,
            wallet_address=sample_trade.wallet_address,
            market_id=sample_trade.market_id,
            fresh_wallet_signal=None,
            size_anomaly_signal=None,
            signals_triggered=0,
            weighted_score=0.2,
            should_alert=False,
        )

        # Act
        result = AlertFormatter(verbosity="detailed").format(assessment)

        # Assert
        assert _field_value(result) is None

    def test_fractional_cents_volume_line_is_shown_in_detailed_mode(
        self, sample_trade: TradeEvent, sample_metadata: MarketMetadata
    ) -> None:
        # Arrange
        assessment = _measured_signal(
            sample_trade,
            sample_metadata,
            verdict=_available_verdict(Decimal("30000.50")),
            impact=Decimal("0.1083"),
        )

        # Act
        result = AlertFormatter(verbosity="detailed").format(assessment)

        # Assert
        assert "Size vs 24h volume: 10.83% of $30,000.50" in result.body

    def test_fractional_cents_volume_field_is_shown_in_the_discord_embed(
        self, sample_trade: TradeEvent, sample_metadata: MarketMetadata
    ) -> None:
        # Arrange
        assessment = _measured_signal(
            sample_trade,
            sample_metadata,
            verdict=_available_verdict(Decimal("30000.50")),
            impact=Decimal("0.1083"),
        )

        # Act
        result = AlertFormatter(verbosity="detailed").format(assessment)

        # Assert
        assert _field_value(result) == "10.83% of $30,000.50"

    def test_measured_volume_falls_back_to_the_market_daily_volume(
        self, sample_trade: TradeEvent, sample_metadata: MarketMetadata
    ) -> None:
        # Arrange
        assessment = _measured_signal(
            sample_trade,
            sample_metadata,
            verdict=None,
            impact=Decimal("0.1083"),
            market_daily=Decimal("50000"),
        )

        # Act
        result = AlertFormatter(verbosity="detailed").format(assessment)

        # Assert
        assert "Size vs 24h volume: 10.83% of $50,000" in result.body

    def test_measured_volume_without_any_daily_volume_shows_the_percentage_only(
        self, sample_trade: TradeEvent, sample_metadata: MarketMetadata
    ) -> None:
        # Arrange
        assessment = _measured_signal(
            sample_trade,
            sample_metadata,
            verdict=None,
            impact=Decimal("0.1083"),
            market_daily=None,
        )

        # Act
        result = AlertFormatter(verbosity="detailed").format(assessment)

        # Assert
        assert "Size vs 24h volume: 10.83%" in result.body

    def test_the_volume_value_is_empty_without_a_size_signal(
        self, sample_trade: TradeEvent
    ) -> None:
        # Arrange
        assessment = RiskAssessment(
            trade_event=sample_trade,
            wallet_address=sample_trade.wallet_address,
            market_id=sample_trade.market_id,
            fresh_wallet_signal=None,
            size_anomaly_signal=None,
            signals_triggered=0,
            weighted_score=0.1,
            should_alert=False,
        )

        # Act
        value = format_volume_comparison_value(assessment)

        # Assert
        assert value == ""

    def test_the_discord_field_is_absent_in_compact_mode_with_a_signal(
        self, sample_trade: TradeEvent, sample_metadata: MarketMetadata
    ) -> None:
        # Arrange
        assessment = _measured_signal(
            sample_trade,
            sample_metadata,
            verdict=None,
            impact=Decimal("0.1000"),
        )

        # Act
        field = format_discord_volume_field("compact", assessment)

        # Assert
        assert field is None

    def test_the_discord_field_is_absent_in_detailed_mode_without_a_signal(
        self, sample_trade: TradeEvent
    ) -> None:
        # Arrange
        assessment = RiskAssessment(
            trade_event=sample_trade,
            wallet_address=sample_trade.wallet_address,
            market_id=sample_trade.market_id,
            fresh_wallet_signal=None,
            size_anomaly_signal=None,
            signals_triggered=0,
            weighted_score=0.1,
            should_alert=False,
        )

        # Act
        field = format_discord_volume_field("detailed", assessment)

        # Assert
        assert field is None


def _discord_footer_text(alert: FormattedAlert) -> object:
    footer = object_mapping(alert.discord_embed.get("footer"))
    if footer is not None:
        return footer.get("text")
    return None


class TestResearchDisclaimer:
    """Tests for FR-060 / PIT-FR-038 research-only disclaimer on every alert surface."""

    def test_canonical_research_disclaimer_constant_matches_contract(self) -> None:
        # Arrange
        expected = (
            "Heuristic research signals are evidence for investigation, "
            "not proof of illegal activity or financial advice."
        )

        # Act
        actual = RESEARCH_DISCLAIMER

        # Assert
        assert actual == expected

    @pytest.mark.parametrize("verbosity", ["detailed", "compact"])
    def test_plain_text_ends_with_note_disclaimer_after_blank_line(
        self,
        verbosity: Literal["compact", "detailed"],
        high_risk_assessment: RiskAssessment,
    ) -> None:
        # Arrange
        formatter = AlertFormatter(verbosity=verbosity)

        # Act
        plain_text = formatter.format(high_risk_assessment).plain_text

        # Assert
        assert plain_text.endswith(f"\n\nNote: {RESEARCH_DISCLAIMER}")

    @pytest.mark.parametrize("verbosity", ["detailed", "compact"])
    def test_discord_embed_footer_renders_canonical_disclaimer(
        self,
        verbosity: Literal["compact", "detailed"],
        high_risk_assessment: RiskAssessment,
    ) -> None:
        # Arrange
        formatter = AlertFormatter(verbosity=verbosity)

        # Act
        footer_text = _discord_footer_text(formatter.format(high_risk_assessment))

        # Assert
        assert footer_text == f"Polymarket Insider Tracker | {RESEARCH_DISCLAIMER}"

    @pytest.mark.parametrize("verbosity", ["detailed", "compact"])
    def test_telegram_markdown_ends_with_italic_escaped_disclaimer(
        self,
        verbosity: Literal["compact", "detailed"],
        high_risk_assessment: RiskAssessment,
    ) -> None:
        # Arrange
        formatter = AlertFormatter(verbosity=verbosity)
        escaped_disclaimer = RESEARCH_DISCLAIMER.replace(".", "\\.")
        expected_line = f"_{escaped_disclaimer}_"

        # Act
        telegram_md = formatter.format(high_risk_assessment).telegram_markdown

        # Assert
        assert telegram_md.endswith(f"\n\n{expected_line}")

    @pytest.mark.parametrize("verbosity", ["detailed", "compact"])
    def test_telegram_markdown_omits_unescaped_disclaimer_period(
        self,
        verbosity: Literal["compact", "detailed"],
        high_risk_assessment: RiskAssessment,
    ) -> None:
        # Arrange
        formatter = AlertFormatter(verbosity=verbosity)

        # Act
        telegram_md = formatter.format(high_risk_assessment).telegram_markdown

        # Assert
        assert RESEARCH_DISCLAIMER not in telegram_md

    def test_detailed_body_ends_with_note_disclaimer_after_blank_line(
        self,
        high_risk_assessment: RiskAssessment,
    ) -> None:
        # Arrange
        formatter = AlertFormatter(verbosity="detailed")

        # Act
        body = formatter.format(high_risk_assessment).body

        # Assert
        assert body.endswith(f"\n\nNote: {RESEARCH_DISCLAIMER}")

    def test_compact_body_ends_with_note_disclaimer_after_single_newline(
        self,
        high_risk_assessment: RiskAssessment,
    ) -> None:
        # Arrange
        formatter = AlertFormatter(verbosity="compact")

        # Act
        body = formatter.format(high_risk_assessment).body

        # Assert
        assert body.endswith(f"\nNote: {RESEARCH_DISCLAIMER}")

    def test_compact_body_has_no_blank_line_before_note_disclaimer(
        self,
        high_risk_assessment: RiskAssessment,
    ) -> None:
        # Arrange
        formatter = AlertFormatter(verbosity="compact")

        # Act
        body = formatter.format(high_risk_assessment).body

        # Assert
        assert not body.endswith(f"\n\nNote: {RESEARCH_DISCLAIMER}")
