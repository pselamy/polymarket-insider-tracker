"""Frozen inputs and collection limits for the issue #455 research replay."""

from __future__ import annotations

import hashlib
import json
import re
import subprocess
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from fractions import Fraction
from pathlib import Path
from typing import TYPE_CHECKING

from polymarket_insider_tracker.detector.fresh_wallet import DEFAULT_MAX_AGE_HOURS
from polymarket_insider_tracker.shapes import object_list, string_keyed
from scripts.pit455.pages import hex_id

if TYPE_CHECKING:
    from scripts.pit455.cli import Study

APPROVAL = (
    "https://github.com/pselamy/polymarket-insider-tracker/issues/455#issuecomment-8239268863"
)
MAX_ATTEMPTS = 300
PILOT_LIMIT = 2
WALLET_PAGE_LIMIT = 3
WALLET_MAX_AGE_SECONDS = int(DEFAULT_MAX_AGE_HOURS * 3600)
PACE_SECONDS = 2
DEADLINE_SECONDS = 15
CONTROL_COUNT = 5
DAY_SECONDS = 86_400
START = int(datetime(2026, 12, 21, tzinfo=UTC).timestamp())
END = int(datetime(2026, 12, 29, tzinfo=UTC).timestamp())
STRIKE_SOURCE = "https://www.cbsnews.com/news/cuba-us-strike-respond-forcefully-further-strikes/"
STRIKE = datetime(2026, 12, 28, 7, tzinfo=UTC)
UNCERTAINTY = timedelta(minutes=15)
SEAL_PATH = "specs/004-truthful-detection-contract/evidence/455-market-seal.json"
UPSTREAM_MAIN = "refs/remotes/pit455-upstream/main"
REPOSITORY = Path(__file__).resolve().parents[2]


@dataclass(frozen=True)
class Market:
    condition: str
    question: str
    event_slug: str
    protocol_version: str
    us_cuba_related: bool
    deadline: int
    turnover: Fraction
    yes_token: str
    no_token: str


@dataclass(frozen=True)
class Selection:
    market: Market
    label: str


@dataclass(frozen=True)
class Seal:
    target: Market
    controls: tuple[Selection, ...]
    fingerprint: str

    def authorize(self, study: Study) -> None:
        conditions = {self.target.condition, *(row.market.condition for row in self.controls)}
        if (study.start, study.end) != (START, END) or study.condition not in conditions:
            raise ValueError("use a sealed condition and the registered study interval")


def _text(record: dict[str, object], key: str) -> str:
    value = record.get(key)
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"market seal requires {key}")
    return value


def _positive_number(record: dict[str, object], key: str) -> Fraction:
    value = Decimal(_text(record, key))
    if not value.is_finite() or value <= 0:
        raise ValueError(f"market seal requires positive {key}")
    return Fraction(value)


def _token(record: dict[str, object], key: str) -> str:
    token = _text(record, key)
    if re.fullmatch(r"[1-9][0-9]{0,77}", token) is None:
        raise ValueError("market seal requires numeric outcome tokens")
    return token


def _market(raw: object) -> Market:
    row = string_keyed(raw)
    if row is None:
        raise ValueError("market seal requires market records")
    deadline = datetime.fromisoformat(_text(row, "deadline_utc"))
    if deadline.tzinfo is None:
        raise ValueError("market seal requires a timezone on deadlines")
    yes, no = _token(row, "yes_token"), _token(row, "no_token")
    if yes == no:
        raise ValueError("market seal requires distinct Yes and No tokens")
    version = _text(row, "protocol_version")
    related = row.get("us_cuba_related")
    if version not in {"v1", "v2"} or not isinstance(related, bool):
        raise ValueError("market seal requires a protocol version and US–Cuba classification")
    return Market(
        hex_id(_text(row, "condition_id"), 64),
        _text(row, "question"),
        _text(row, "event_slug").casefold(),
        version,
        related,
        int(deadline.timestamp()),
        _positive_number(row, "turnover_usd"),
        yes,
        no,
    )


def eligible_market(target: Market, candidate: Market) -> bool:
    subject = f"{candidate.question} {candidate.event_slug}".casefold()
    cuba = re.search(r"\bcuba(?:n)?\b", subject)
    return (
        candidate.condition != target.condition
        and candidate.event_slug != target.event_slug
        and candidate.protocol_version == target.protocol_version
        and not candidate.us_cuba_related
        and cuba is None
        and abs(candidate.deadline - target.deadline) <= DAY_SECONDS
        and target.turnover / 2 <= candidate.turnover <= target.turnover * 2
    )


def _distance(target: Market, candidate: Market) -> tuple[Fraction, str]:
    ratio = candidate.turnover / target.turnover
    return max(ratio, 1 / ratio), candidate.condition


def _choose(target: Market, candidates: list[Market]) -> tuple[Market, ...]:
    if len({row.condition for row in candidates}) != len(candidates):
        raise ValueError("duplicate candidate in market seal")
    eligible = (row for row in candidates if eligible_market(target, row))
    return tuple(sorted(eligible, key=lambda row: _distance(target, row))[:CONTROL_COUNT])


def _list(document: dict[str, object], key: str) -> list[object]:
    values = object_list(document.get(key))
    if values is None:
        raise ValueError(f"market seal requires a {key} list")
    return values


def _selection(raw: object) -> tuple[str, str]:
    entry = string_keyed(raw)
    if entry is None:
        raise ValueError("market seal requires control records")
    label = _text(entry, "label")
    if label not in {"no_identified_event", "independent_event", "insufficient_evidence"}:
        raise ValueError("market seal requires a blinded event label")
    return hex_id(_text(entry, "condition_id"), 64), label


def parse_seal(content: bytes) -> Seal:
    document = string_keyed(json.loads(content))
    if document is None or document.get("target") is None:
        raise ValueError("the market catalog is still pending")
    _text(document, "snapshot_provenance")
    if document.get("as_of_utc") != datetime.fromtimestamp(START, UTC).isoformat():
        raise ValueError("market seal requires the registered turnover snapshot")
    target = _market(document["target"])
    if not target.us_cuba_related:
        raise ValueError("market seal must classify the Cuba target as US–Cuba related")
    controls = _controls(document, target)
    return Seal(target, controls, hashlib.sha256(content).hexdigest())


def _controls(document: dict[str, object], target: Market) -> tuple[Selection, ...]:
    markets = _choose(target, [_market(raw) for raw in _list(document, "candidates")])
    labels = [_selection(raw) for raw in _list(document, "controls")]
    if len(markets) != CONTROL_COUNT or [row.condition for row in markets] != [
        a for a, _ in labels
    ]:
        raise ValueError("market seal must name exactly the five eligible controls in ranked order")
    return tuple(
        Selection(market, label) for market, (_, label) in zip(markets, labels, strict=True)
    )


def load_merged_seal() -> Seal:
    content = (REPOSITORY / SEAL_PATH).read_bytes()
    sealed = parse_seal(content)
    result = subprocess.run(
        ["git", "show", f"{UPSTREAM_MAIN}:{SEAL_PATH}"],
        cwd=REPOSITORY,
        capture_output=True,
        check=False,
    )
    if result.returncode or result.stdout != content:
        raise ValueError("collection requires the same market seal on upstream main")
    return sealed


def period(second: int) -> str:
    recorded = datetime.fromtimestamp(second, UTC)
    if recorded < STRIKE - UNCERTAINTY:
        return "before"
    if recorded <= STRIKE + UNCERTAINTY:
        return "uncertain"
    return "after"
