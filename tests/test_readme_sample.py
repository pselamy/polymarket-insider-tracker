"""The README sample alert is the real AlertFormatter output for a fixture assessment.

The block between the sample-alert markers in README.md must equal the plain-text rendering of
the fixture below, so the documentation cannot drift from what the formatter emits. The example
picture carries the same lines.
"""

from __future__ import annotations

import itertools
import re
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from xml.etree import ElementTree

import pytest
from markdown_it import MarkdownIt
from markdown_it.token import Token

from polymarket_insider_tracker.alerter.formatter import RESEARCH_DISCLAIMER, AlertFormatter
from polymarket_insider_tracker.detector.models import RiskAssessment, SizeAnomalySignal
from polymarket_insider_tracker.detector.scorer import RiskScorer
from polymarket_insider_tracker.detector.volume_state import (
    SizeVolumeEvidence,
    VolumeState,
    VolumeVerdict,
)
from polymarket_insider_tracker.ingestor.models import MarketMetadata, TradeEvent
from tests.hidden_markdown import HIDDEN_ON_GITHUB, hide

REPO_ROOT = Path(__file__).resolve().parent.parent
SAMPLE_BLOCK = re.compile(
    r"<!-- sample-alert:start -->\n```text\n(.*?)\n```\n<!-- sample-alert:end -->",
    re.DOTALL,
)
EXAMPLE_IMAGE = "docs/images/example-alert.svg"
FLOW_IMAGE = "docs/images/trade-to-alert.svg"
THRESHOLD_LABEL = "alert threshold"
SVG_TEXT = "{http://www.w3.org/2000/svg}text"
SAMPLE_END_MARKER = "<!-- sample-alert:end -->"
ARCHITECTURE_HEADING = "Architecture"
PICTURE_ONLY_WAYS: dict[str, str] = {
    "dark theme only": "![Picture]({}#gh-dark-mode-only)",
    "light theme only": "![Picture]({}#gh-light-mode-only)",
    "other picture in the dark theme": (
        '<picture><source media="(prefers-color-scheme: dark)" srcset="other.svg">'
        '<img alt="Picture" src="{}"></picture>'
    ),
    "no size": '<img alt="Picture" src="{}" width="0" height="0">',
    "no alternative text": "![]({})",
}


README_WALKTHROUGH_TRADE = TradeEvent(
    market_id="market_abc123",
    trade_id="tx_001",
    wallet_address="0x7a3c9e2f0d4b8a61c5e7f3b2d9a0c4e8f1a2f91d",
    side="BUY",
    outcome="Yes",
    outcome_index=0,
    price=Decimal("0.65"),
    size=Decimal("5000"),
    timestamp=datetime(2026, 10, 20, 12, 0, tzinfo=UTC),
    asset_id="token_123",
    event_title="Will X announce Y by March 2026?",
)
README_WALKTHROUGH_MARKET = MarketMetadata(
    condition_id="market_abc123",
    question="Will X announce Y by March 2026?",
    description="",
    tokens=(),
    category="science",
)


def _fixture_assessment() -> RiskAssessment:
    trade = README_WALKTHROUGH_TRADE
    metadata = README_WALKTHROUGH_MARKET
    verdict = VolumeVerdict(
        state=VolumeState.AVAILABLE,
        reason="gamma",
        daily_volume=Decimal("10000"),
        present=True,
        raw=None,
        source=None,
        acquired_at=None,
        age_seconds=None,
    )
    evidence = SizeVolumeEvidence(
        verdict=verdict,
        volume_impact_measured=Decimal("0.3250"),
        niche_basis="numeric",
        category="science",
        category_source="metadata",
    )
    signal = SizeAnomalySignal(
        trade_event=trade,
        market_metadata=metadata,
        volume_impact=0.325,
        book_impact=0.0,
        is_niche_market=True,
        confidence=0.75,
        factors={},
        volume_evidence=evidence,
        volume_impact_measured=Decimal("0.3250"),
    )
    return RiskAssessment(
        trade_event=trade,
        wallet_address=trade.wallet_address,
        market_id=trade.market_id,
        fresh_wallet_signal=None,
        size_anomaly_signal=signal,
        signals_triggered=1,
        weighted_score=0.45,
        should_alert=True,
        scoring_config=RiskScorer(alert_threshold=0.4).scoring_config,
    )


def _rendered_fixture() -> str:
    return AlertFormatter(verbosity="detailed").format(_fixture_assessment()).plain_text


FOLDED_SAMPLE = f"""<details>
<summary>The same alert as text</summary>

<!-- sample-alert:start -->
```text
{_rendered_fixture()}
```
{SAMPLE_END_MARKER}

</details>
"""


def _extract_sample_alert(readme_text: str) -> str:
    match = SAMPLE_BLOCK.search(readme_text)
    return "" if match is None else match.group(1)


def _readme_sample() -> str:
    return _extract_sample_alert(_readme_text())


def _readme_text() -> str:
    return (REPO_ROOT / "README.md").read_text(encoding="utf-8")


def _picture_lines(css_class: str) -> list[str]:
    picture = ElementTree.parse(REPO_ROOT / EXAMPLE_IMAGE)
    return [
        "".join(element.itertext())
        for element in picture.iter(SVG_TEXT)
        if css_class in element.get("class", "").split()
    ]


def _outbound_risk_score_cells() -> tuple[str, str]:
    text = (REPO_ROOT / "docs/alert-data.md").read_text(encoding="utf-8")
    row = next(line for line in text.splitlines() if line.startswith("| Risk score,"))
    _, _, discord, telegram, _ = re.split(r"(?<!\\)\|", row)
    return discord, telegram


def _fence_lines(text: str) -> list[str]:
    return [line for line in text.splitlines() if line.lstrip().startswith("```")]


def _heading_texts(text: str) -> list[str]:
    tokens = MarkdownIt("commonmark").parse(text)
    return [
        tokens[index + 1].content
        for index, token in enumerate(tokens)
        if token.type == "heading_open"
    ]


def _block_shape(block: Token) -> tuple[str, int, str, str]:
    return block.type, block.level, block.info, block.content


def _without_folded_sample(blocks: list[Token]) -> list[Token]:
    """The page's blocks without the folded sample, when the page renders it as written."""
    page = [_block_shape(block) for block in blocks]
    sample = [_block_shape(block) for block in MarkdownIt("commonmark").parse(FOLDED_SAMPLE)]
    size = len(sample)
    start = next((i for i in range(len(page)) if page[i : i + size] == sample), len(page))
    return blocks[:start] + blocks[start + size :]


def _has_raw_html(blocks: list[Token]) -> bool:
    children = itertools.chain.from_iterable(block.children or [] for block in blocks)
    return any(token.type.startswith("html_") for token in itertools.chain(blocks, children))


def _lone_picture(block: Token) -> list[Token]:
    """The picture, when it stands alone in its paragraph."""
    children = block.children or []
    return children if [child.type for child in children] == ["image"] else []


def _shows_a_file(picture: Token) -> bool:
    return bool(picture.content) and (REPO_ROOT / str(picture.attrs["src"])).is_file()


def _visible_pictures(text: str) -> list[str]:
    """Sources of the pictures a reader sees: an existing file with alternative text.

    Raw HTML can hide what follows it, so the folded sample is the only HTML the page may have.
    The whole page is parsed first: without the sample's text, the lines around it read differently.
    """
    blocks = _without_folded_sample(MarkdownIt("commonmark").parse(text))
    if _has_raw_html(blocks):
        return []
    pictures = itertools.chain.from_iterable(map(_lone_picture, blocks))
    return [str(picture.attrs["src"]) for picture in pictures if _shows_a_file(picture)]


def _picture_markdown(text: str, image: str) -> str:
    return next(line for line in text.splitlines() if line.endswith(f"]({image})"))


def test_readme_sample_alert_is_the_formatter_output() -> None:
    # Arrange
    expected = _rendered_fixture()

    # Act
    sample = _readme_sample()

    # Assert
    assert sample == expected


def test_readme_example_picture_shows_the_formatter_output() -> None:
    # Arrange
    expected = [line for line in _rendered_fixture().splitlines() if line]

    # Act
    picture = _picture_lines("alert")

    # Assert
    assert picture == expected


def test_readme_example_picture_says_the_trade_is_invented() -> None:
    # Arrange
    expected = ["EXAMPLE: invented trade, alert threshold lowered to 0.40"]

    # Act
    label = _picture_lines("label")

    # Assert
    assert label == expected


@pytest.mark.parametrize("image", [EXAMPLE_IMAGE, FLOW_IMAGE])
def test_the_readme_shows_the_picture_with_alt_text(image: str) -> None:
    # Arrange
    text = _readme_text()

    # Act
    pictures = _visible_pictures(text)

    # Assert
    assert image in pictures


@pytest.mark.parametrize("way", HIDDEN_ON_GITHUB)
@pytest.mark.parametrize("image", [EXAMPLE_IMAGE, FLOW_IMAGE])
def test_the_picture_check_fails_when_github_hides_the_picture(image: str, way: str) -> None:
    # Arrange
    picture = _picture_markdown(_readme_text(), image)
    text = _readme_text().replace(picture, hide(picture, way), 1)

    # Act
    pictures = _visible_pictures(text)

    # Assert
    assert image not in pictures


@pytest.mark.parametrize("replacement", PICTURE_ONLY_WAYS.values(), ids=PICTURE_ONLY_WAYS)
@pytest.mark.parametrize("image", [EXAMPLE_IMAGE, FLOW_IMAGE])
def test_the_picture_check_fails_when_not_every_reader_sees_it(
    image: str, replacement: str
) -> None:
    # Arrange
    picture = _picture_markdown(_readme_text(), image)
    text = _readme_text().replace(picture, replacement.format(image), 1)

    # Act
    pictures = _visible_pictures(text)

    # Assert
    assert image not in pictures


@pytest.mark.parametrize("line", range(1, len(FOLDED_SAMPLE.splitlines()) + 1))
@pytest.mark.parametrize("image", [EXAMPLE_IMAGE, FLOW_IMAGE])
def test_the_picture_check_fails_right_below_any_line_of_the_folded_sample(
    image: str, line: int
) -> None:
    # Arrange
    picture = _picture_markdown(_readme_text(), image)
    sample = FOLDED_SAMPLE.splitlines()
    sample.insert(line, picture)
    page = _readme_text().replace(picture, "", 1)
    text = page.replace(FOLDED_SAMPLE, "\n".join(sample) + "\n", 1)

    # Act
    pictures = _visible_pictures(text)

    # Assert
    assert image not in pictures


def test_the_picture_check_fails_when_the_folded_sample_swallows_the_next_section() -> None:
    # Arrange
    text = _readme_text().replace("\n</details>\n", "", 1) + "\n</details>\n"

    # Act
    pictures = _visible_pictures(text)

    # Assert
    assert FLOW_IMAGE not in pictures


def test_outbound_docs_disclose_the_alert_threshold_where_a_channel_sends_it() -> None:
    # Arrange
    alert = AlertFormatter(verbosity="detailed").format(_fixture_assessment())
    payloads = (str(alert.discord_embed), alert.telegram_markdown)

    # Act
    disclosed = [THRESHOLD_LABEL in cell for cell in _outbound_risk_score_cells()]

    # Assert
    assert disclosed == [THRESHOLD_LABEL in payload for payload in payloads]


def test_outbound_never_sent_list_leaves_out_the_alert_threshold() -> None:
    # Arrange
    text = (REPO_ROOT / "docs/alert-data.md").read_text(encoding="utf-8")

    # Act
    never_sent = text.split("**Never sent in outbound alert payloads**", 1)[1]

    # Assert
    assert "`alert_threshold`" not in never_sent


def test_the_sample_closing_fence_is_on_its_own_line() -> None:
    # Arrange
    lines = _readme_text().splitlines()

    # Act
    end_index = lines.index(SAMPLE_END_MARKER)

    # Assert
    assert lines[end_index - 1] == "```"


def test_the_readme_has_an_even_number_of_fence_lines() -> None:
    # Arrange
    fences = _fence_lines(_readme_text())

    # Act
    count = len(fences)

    # Assert
    assert count % 2 == 0


def test_the_architecture_heading_is_parsed_as_a_heading_outside_any_code_block() -> None:
    # Arrange
    text = _readme_text()

    # Act
    headings = _heading_texts(text)

    # Assert
    assert ARCHITECTURE_HEADING in headings


def test_readme_sample_alert_ends_with_canonical_research_disclaimer() -> None:
    # Arrange
    expected_suffix = f"\n\nNote: {RESEARCH_DISCLAIMER}"

    # Act
    sample = _readme_sample()

    # Assert
    assert sample.endswith(expected_suffix)


def test_readme_sample_parity_fails_when_disclaimer_is_missing() -> None:
    # Arrange
    rendered = _rendered_fixture()
    drifted_readme = _readme_text().replace(f"\n\nNote: {RESEARCH_DISCLAIMER}", "", 1)

    # Act
    extracted = _extract_sample_alert(drifted_readme)

    # Assert
    assert extracted != rendered


def test_readme_sample_parity_fails_when_sample_differs_from_formatter() -> None:
    # Arrange
    rendered = _rendered_fixture()
    drifted_readme = _readme_text().replace("Risk Score: 0.45 (LOW)", "Risk Score: 0.46 (LOW)", 1)

    # Act
    extracted = _extract_sample_alert(drifted_readme)

    # Assert
    assert extracted != rendered
