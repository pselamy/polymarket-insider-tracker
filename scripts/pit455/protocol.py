"""Frozen inputs and collection limits for the issue #455 research replay."""

from __future__ import annotations

import hashlib
import json
import re
import subprocess
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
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
CATALOG_APPROVAL: str | None = None
CATALOG_TAG_ID: int | None = None
PARTIAL_REPLAY_APPROVAL: str | None = None
MAX_ATTEMPTS = 300
CATALOG_LIMIT = 5
CATALOG_PAGE_SIZE = 100
CATALOG_URL = "https://gamma-api.polymarket.com/events/keyset"
CONTROL_DRAW = "PIT #455 comparison market draw v1:"
WALLET_DRAW = "PIT #455 wallet history order v1:"
TARGET_QUESTION = "US strike on Cuba by December 31?"
COMPARISON_LABEL = "comparison"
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
    topic_tag_id: int
    deadline: int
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

    @property
    def markets(self) -> tuple[Market, ...]:
        return (self.target, *(row.market for row in self.controls))

    def authorize(self, study: Study) -> None:
        conditions = {row.condition for row in self.markets}
        if (study.start, study.end) != (START, END) or study.condition not in conditions:
            raise ValueError("use a sealed condition and the registered study interval")


def required_text(record: dict[str, object], key: str) -> str:
    value = record.get(key)
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"market seal requires {key}")
    return value


def _token(record: dict[str, object], key: str) -> str:
    token = required_text(record, key)
    if re.fullmatch(r"[1-9][0-9]{0,77}", token) is None:
        raise ValueError("market seal requires numeric outcome tokens")
    return token


def _deadline(row: dict[str, object]) -> int:
    deadline = datetime.fromisoformat(required_text(row, "deadline_utc"))
    if deadline.tzinfo is None:
        raise ValueError("market seal requires a timezone on deadlines")
    return int(deadline.timestamp())


def _market_identity(row: dict[str, object]) -> tuple[int, str, str]:
    version = required_text(row, "protocol_version")
    tag = row.get("topic_tag_id")
    if version not in {"v1", "v2"} or type(tag) is not int or tag <= 0:
        raise ValueError("market seal requires a protocol version and numeric topic tag")
    yes, no = _token(row, "yes_token"), _token(row, "no_token")
    if yes == no:
        raise ValueError("market seal requires distinct Yes and No tokens")
    return tag, yes, no


def parse_market(raw: object) -> Market:
    row = string_keyed(raw)
    if row is None:
        raise ValueError("market seal requires market records")
    tag, yes, no = _market_identity(row)
    return Market(
        hex_id(required_text(row, "condition_id"), 64),
        required_text(row, "question"),
        required_text(row, "event_slug").casefold(),
        tag,
        _deadline(row),
        yes,
        no,
    )


def eligible_market(target: Market, candidate: Market) -> bool:
    subject = f"{candidate.question} {candidate.event_slug}".casefold()
    cuba = re.search(r"\b(?:cuba(?:n)?|havana)\b", subject)
    return (
        candidate.event_slug != target.event_slug
        and candidate.topic_tag_id == target.topic_tag_id
        and cuba is None
        and abs(candidate.deadline - target.deadline) <= DAY_SECONDS
    )


def draw_key(phrase: str, identifier: str) -> tuple[str, str]:
    return hashlib.sha256(f"{phrase}{identifier}".encode()).hexdigest(), identifier


def choose_controls(target: Market, candidates: list[Market]) -> tuple[Market, ...]:
    conditions = {target.condition, *(row.condition for row in candidates)}
    if len(conditions) != len(candidates) + 1:
        raise ValueError("duplicate candidate in market seal")
    eligible = filter(lambda row: eligible_market(target, row), candidates)
    events: dict[str, Market] = {}
    for market in sorted(eligible, key=lambda row: draw_key(CONTROL_DRAW, row.condition)):
        events.setdefault(market.event_slug, market)
    return tuple(events.values())[:CONTROL_COUNT]


def required_list(document: dict[str, object], key: str) -> list[object]:
    values = object_list(document.get(key))
    if values is None:
        raise ValueError(f"market seal requires a {key} list")
    return values


def parse_seal(content: bytes) -> Seal:
    document = string_keyed(json.loads(content))
    if document is None or document.get("target") is None:
        raise ValueError("the market catalog is still pending")
    required_text(document, "catalog_provenance")
    target = parse_market(document["target"])
    if target.question.casefold() != TARGET_QUESTION.casefold():
        raise ValueError("market seal must identify the registered Cuba target question")
    controls = _controls(document, target)
    return Seal(target, controls, hashlib.sha256(content).hexdigest())


def _controls(document: dict[str, object], target: Market) -> tuple[Selection, ...]:
    markets = choose_controls(
        target, [parse_market(raw) for raw in required_list(document, "candidates")]
    )
    ids = required_list(document, "controls")
    if len(markets) != CONTROL_COUNT or [row.condition for row in markets] != ids:
        raise ValueError("market seal must name exactly the five eligible controls in ranked order")
    return tuple(Selection(market, COMPARISON_LABEL) for market in markets)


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
