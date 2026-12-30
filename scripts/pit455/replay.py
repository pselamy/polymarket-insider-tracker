"""Replay saved public trade pages without opening any network connections."""

from __future__ import annotations

import asyncio
import json
import logging
from bisect import bisect_left
from dataclasses import dataclass
from decimal import Decimal
from functools import cached_property
from typing import TYPE_CHECKING

from absl import flags

from polymarket_insider_tracker.detector.fresh_wallet import (
    DEFAULT_MAX_AGE_HOURS,
    DEFAULT_MIN_TRADE_SIZE,
)
from polymarket_insider_tracker.detector.scorer import (
    RiskScorer,
    SignalBundle,
    quantize_score_value,
)
from polymarket_insider_tracker.detector.size_anomaly import SizeAnomalyDetector
from polymarket_insider_tracker.ingestor.v2_page import V2SourceError
from scripts.pit455 import cli
from scripts.pit455.pages import Query, Walk, candidate_wallets, study_trades
from scripts.spec004_evidence.real_scoring import UNKNOWN_AGE_CONFIDENCE, two_group_score

if TYPE_CHECKING:
    from pathlib import Path

    from polymarket_insider_tracker.ingestor.models import MarketMetadata
    from polymarket_insider_tracker.ingestor.trade_rows import TradeObservation
    from scripts.pit455.cli import Study

DISCLAIMER = "Suspicious timing is not proof."


class MinimalMarket:
    async def get_market(self, _condition_id: str, /) -> MarketMetadata | None:
        return None


@dataclass(frozen=True)
class MarketVolume:
    timestamps: list[int]
    totals: list[Decimal]

    @classmethod
    def from_walk(cls, walk: Walk) -> MarketVolume:
        timestamps: list[int] = []
        totals = [Decimal(0)]
        for row in sorted(walk.trades().values(), key=lambda row: row.provider_timestamp):
            timestamps.append(row.provider_timestamp)
            totals.append(totals[-1] + row.event.notional_value)
        return cls(timestamps, totals)

    def before(self, second: int) -> Decimal:
        start = bisect_left(self.timestamps, second - 86_400)
        end = bisect_left(self.timestamps, second)
        return self.totals[end] - self.totals[start]


@dataclass(frozen=True)
class WalletHistory:
    address: str
    walk: Walk

    @cached_property
    def matching_trades(self) -> dict[str, TradeObservation]:
        return {
            key: row
            for key, row in self.walk.trades().items()
            if row.event.wallet_address.lower() == self.address
        }

    def age(self, observation: TradeObservation) -> int | None:
        if not self.walk.complete or observation.identity not in self.matching_trades:
            return None
        return observation.provider_timestamp - self.first_second

    @cached_property
    def first_second(self) -> int:
        return min(row.provider_timestamp for row in self.matching_trades.values())


class ReplayScoring:
    def __init__(self) -> None:
        self.size = SizeAnomalyDetector(MinimalMarket())
        self.scorer = RiskScorer()

    async def score(self, row: TradeObservation, volume: Decimal, age: int | None) -> Decimal:
        trade = row.event
        size = (
            await self.size.evaluate(trade, evaluated_at=trade.timestamp, daily_volume=volume)
        ).signal
        if age is not None and age <= DEFAULT_MAX_AGE_HOURS * 3600:
            return two_group_score(
                UNKNOWN_AGE_CONFIDENCE,
                None if size is None else (size.confidence, size.is_niche_market),
            )
        default, _ = self.scorer.calculate_weighted_score(SignalBundle(trade, None, size))
        return quantize_score_value(default)

    async def report_row(
        self, row: TradeObservation, volume: Decimal, age: int | None
    ) -> dict[str, object]:
        trade = row.event
        baseline = await self.score(row, volume, None)
        proxy = await self.score(row, volume, age)
        threshold = quantize_score_value(self.scorer.alert_threshold)
        address = trade.wallet_address.lower()
        return {
            "account": f"{address[:8]}…{address[-4:]}",
            "time": trade.timestamp.isoformat(),
            "side": trade.side,
            "outcome_token": trade.asset_id,
            "price": str(trade.price),
            "prior_24h_taker_notional": str(volume),
            "seconds_since_first_observed_polymarket_trade": age,
            "wallet_history": _history_status(trade.notional_value, age),
            "alert_threshold": str(threshold),
            "default_score": str(baseline),
            "default_flag": baseline >= threshold,
            "new_wallet_score": str(proxy),
            "new_wallet_flag": proxy >= threshold,
        }


def _history_status(notional: Decimal, age: int | None) -> str:
    if notional < DEFAULT_MIN_TRADE_SIZE:
        return "below_trade_minimum"
    return "available" if age is not None else "unknown"


async def replay(folder: Path, condition: str, start: int, end: int) -> list[dict[str, object]]:
    participants = Walk(folder, Query("condition", condition)).load()
    takers = Walk(folder, Query("condition", condition, taker_only=True)).load()
    if not participants.complete or not takers.complete:
        raise ValueError("replay requires both complete market walks")
    rows = study_trades(participants, start, end)
    volume = MarketVolume.from_walk(takers)
    histories = {
        wallet: WalletHistory(wallet, Walk(folder, Query("user", wallet, end=end - 1)).load())
        for wallet in candidate_wallets(rows)
    }
    scoring = ReplayScoring()
    return [await _evaluate(row, histories, volume, scoring) for row in rows]


async def _evaluate(
    row: TradeObservation,
    histories: dict[str, WalletHistory],
    volume: MarketVolume,
    scoring: ReplayScoring,
) -> dict[str, object]:
    history = histories.get(row.event.wallet_address.lower())
    age = None
    if history is not None and row.event.notional_value >= DEFAULT_MIN_TRADE_SIZE:
        age = history.age(row)
    return await scoring.report_row(row, volume.before(row.provider_timestamp), age)


def _print_report(job: Study) -> None:
    logging.getLogger("polymarket_insider_tracker").setLevel(logging.ERROR)
    try:
        rows = asyncio.run(replay(job.folder, job.condition, job.start, job.end))
    except OSError as exc:
        raise ValueError(f"could not read capture: {type(exc).__name__}") from None
    except V2SourceError as exc:
        raise ValueError(str(exc)) from None
    print(
        json.dumps(
            {"market": job.condition, "start": job.start, "end": job.end, "disclaimer": DISCLAIMER}
        )
    )
    for row in rows:
        print(json.dumps(row))


if __name__ == "__main__":
    settings = cli.StudyFlags.define()
    flags.adopt_module_key_flags(cli)
    cli.run(settings, _print_report)
