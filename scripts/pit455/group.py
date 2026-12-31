"""Case-derived offline group signal for the registered binary markets."""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterable, Iterator
from dataclasses import dataclass, field
from decimal import Decimal
from heapq import merge
from itertools import groupby
from operator import attrgetter
from typing import TYPE_CHECKING

from scripts.pit455.protocol import WALLET_MAX_AGE_SECONDS

if TYPE_CHECKING:
    from scripts.pit455.protocol import Market
    from scripts.pit455.replay import Assessment

WINDOW = 3_600
MIN_ACCOUNTS = 10
MIN_TOTAL = Decimal("2500")
DIRECTIONS = {-1: "no", 1: "yes"}
GROUP_CAVEAT = "The group rule was drawn from the Cuba case, which provides no independent test."


@dataclass(frozen=True)
class Change:
    second: int
    address: str
    toward_yes: Decimal
    expires: int


@dataclass
class Window:
    wallet_net: dict[str, Decimal] = field(default_factory=dict[str, Decimal])
    counts: Counter[int] = field(default_factory=Counter[int])
    totals: dict[int, Decimal] = field(default_factory=lambda: {-1: Decimal(0), 1: Decimal(0)})

    def adjust(self, change: Change) -> None:
        previous = self.wallet_net.get(change.address, Decimal(0))
        revised = previous + change.toward_yes
        self._shift(previous, -1)
        self._shift(revised, 1)
        self.wallet_net[change.address] = revised

    def _shift(self, net: Decimal, count: int) -> None:
        if net:
            direction = 1 if net > 0 else -1
            self.counts[direction] += count
            self.totals[direction] += count * abs(net)

    def advance(self, batch: Iterable[Change]) -> set[int]:
        for change in batch:
            self.adjust(change)
        return self.crossing_directions()

    def crossing_directions(self) -> set[int]:
        return {
            direction
            for direction, count in self.counts.items()
            if count >= MIN_ACCOUNTS and self.totals[direction] >= MIN_TOTAL
        }


def mapped(assessment: Assessment, market: Market) -> bool:
    return assessment.observation.event.asset_id in {market.yes_token, market.no_token}


def _change(assessment: Assessment, market: Market) -> Change | None:
    age = assessment.age
    if age is None or age > WALLET_MAX_AGE_SECONDS or not mapped(assessment, market):
        return None
    trade = assessment.observation.event
    toward_yes = (trade.side == "BUY") == (trade.asset_id == market.yes_token)
    second = assessment.observation.provider_timestamp
    expires = second + min(WINDOW, WALLET_MAX_AGE_SECONDS - age) + 1
    return Change(
        second,
        trade.wallet_address.casefold(),
        trade.notional_value if toward_yes else -trade.notional_value,
        expires,
    )


def _expire(change: Change) -> Change:
    return Change(change.expires, change.address, -change.toward_yes, change.expires)


def episodes(rows: list[Assessment], market: Market) -> Iterator[tuple[int, str]]:
    additions = [change for row in rows if (change := _change(row, market)) is not None]
    expired = sorted(map(_expire, additions), key=attrgetter("second"))
    timeline = merge(additions, expired, key=attrgetter("second"))
    window = Window()
    active: set[int] = set()
    for second, batch in groupby(timeline, key=lambda change: change.second):
        now = window.advance(batch)
        for direction in sorted(now - active):
            yield second, DIRECTIONS[direction]
        active = now
