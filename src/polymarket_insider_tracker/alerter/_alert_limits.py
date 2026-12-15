"""Bound channel payloads while keeping original link destinations intact."""

from __future__ import annotations

import re
from collections.abc import Callable
from dataclasses import replace
from typing import Literal, TypeVar, cast

from polymarket_insider_tracker.detector.models import RiskAssessment

T = TypeVar("T")
_ESCAPE = r"\\[\x01-\x7e]"
_TEXT = rf"(?:{_ESCAPE}|[^\\_*\[\]()~`>#+=|{{}}.!-])"
_CODE = rf"(?:{_ESCAPE}|[^\\`])"
_URL = rf"(?:{_ESCAPE}|[^\\)])"
_TOKEN = re.compile(
    rf"(?P<text>{_TEXT})|\*(?P<bold>{_TEXT}*)\*|_(?P<italic>{_TEXT}*)_|"
    rf"`(?P<code>{_CODE}*)`|\[(?P<link>{_TEXT}*)\]\({_URL}*\)"
)
_UNESCAPE = re.compile(r"\\(.)", re.DOTALL)


def _utf16_length(text: str) -> int:
    return len(text.encode("utf-16-le", errors="surrogatepass")) // 2


def telegram_length(message: str) -> int:
    """Count visible UTF-16 units in the MarkdownV2 constructs the formatter emits."""
    return sum(
        _utf16_length(_UNESCAPE.sub(r"\1", match.group(match.lastgroup or "text")))
        for match in _TOKEN.finditer(message)
    )


def discord_fits(embed: dict[str, object]) -> bool:
    """Check all text-bearing embed limits used by the formatter."""
    title = cast(str, embed["title"])
    footer = cast(dict[str, str], embed["footer"])["text"]
    fields = cast(list[dict[str, object]], embed["fields"])
    values = [cast(str, field["value"]) for field in fields]
    names = [cast(str, field["name"]) for field in fields]
    return (
        _utf16_length(title) <= 256
        and _utf16_length(footer) <= 2048
        and all(_utf16_length(value) <= 1024 for value in values)
        and _utf16_length(title) + _utf16_length(footer) + sum(map(_utf16_length, values + names))
        <= 6000
    )


def _shortened(text: str, length: int) -> str:
    if length >= len(text):
        return text
    return text[: max(0, length - 1)] + "…"


def _replace_text(
    assessment: RiskAssessment, name: Literal["event_title", "market_slug", "outcome"], value: str
) -> RiskAssessment:
    trade = assessment.trade_event
    if name == "event_title":
        trade = replace(trade, event_title=value)
    elif name == "market_slug":
        trade = replace(trade, market_slug=value)
    else:
        trade = replace(trade, outcome=value)
    return replace(assessment, trade_event=trade)


def _fit_text(
    assessment: RiskAssessment,
    name: Literal["event_title", "market_slug", "outcome"],
    fits: Callable[[RiskAssessment], bool],
) -> RiskAssessment:
    original = getattr(assessment.trade_event, name)
    if not original or fits(assessment):
        return assessment

    def fits_length(length: int) -> bool:
        candidate = _replace_text(assessment, name, _shortened(original, length))
        return fits(candidate)

    length = _fit_length(len(original), fits_length)
    return _replace_text(assessment, name, _shortened(original, length))


def _fit_length(high: int, fits: Callable[[int], bool]) -> int:
    low = 1
    while low < high:
        middle = (low + high + 1) // 2
        if fits(middle):
            low = middle
        else:
            high = middle - 1
    return low


def _in_domain(assessment: RiskAssessment) -> bool:
    trade = assessment.trade_event
    if not all(value.is_finite() for value in (trade.notional_value, trade.size, trade.price)):
        return False
    return (
        trade.notional_value < 10**15
        and trade.size < 10**15
        and 0 <= trade.price <= 1
        and 0 <= assessment.weighted_score <= 1
    )


def bound_alert(
    assessment: RiskAssessment,
    links: dict[str, str],
    render: Callable[[RiskAssessment, dict[str, str]], T],
    fits_payload: Callable[[T], bool],
    link_limits: dict[str, int],
) -> T:
    """Shorten visible free text in contract order, omitting impossible links."""
    if not _in_domain(assessment):
        return render(assessment, links)
    channel_links = {
        key: value for key, value in links.items() if _utf16_length(value) <= link_limits[key]
    }

    def fits(candidate: RiskAssessment) -> bool:
        return fits_payload(render(candidate, channel_links))

    assessment = _fit_assessment(assessment, fits)
    if not fits(assessment):
        channel_links.pop("market", None)
    return render(assessment, channel_links)


def _fit_assessment(
    assessment: RiskAssessment, fits: Callable[[RiskAssessment], bool]
) -> RiskAssessment:
    for name in ("event_title", "market_slug", "outcome"):
        assessment = _fit_text(assessment, name, fits)
    return assessment
