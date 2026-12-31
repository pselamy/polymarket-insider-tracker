"""Replay saved public trade pages without opening any network connections."""

from __future__ import annotations

from bisect import bisect_left
from dataclasses import dataclass
from decimal import Decimal
from functools import cached_property
from typing import TYPE_CHECKING

from polymarket_insider_tracker.detector.fresh_wallet import DEFAULT_MIN_TRADE_SIZE
from polymarket_insider_tracker.detector.scorer import (
    DEFAULT_ALERT_THRESHOLD,
    RiskScorer,
    SignalBundle,
    quantize_score_value,
)
from polymarket_insider_tracker.detector.size_anomaly import SizeAnomalyDetector
from scripts.pit455.pages import Query, TradeRows, Walk, study_trades, wallet_anchors, wallet_query
from scripts.pit455.protocol import DAY_SECONDS, WALLET_MAX_AGE_SECONDS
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
        return cls.from_trades(walk.trade_rows())

    @classmethod
    def from_trades(cls, trades: TradeRows) -> MarketVolume:
        timestamps: list[int] = []
        totals = [Decimal(0)]
        for row in sorted(trades.valid.values(), key=lambda row: row.provider_timestamp):
            timestamps.append(row.provider_timestamp)
            totals.append(totals[-1] + row.event.notional_value)
        return cls(timestamps, totals)

    def before(self, second: int) -> Decimal:
        return self.between(second - DAY_SECONDS, second)

    def between(self, first: int, last: int) -> Decimal:
        start = bisect_left(self.timestamps, first)
        end = bisect_left(self.timestamps, last)
        return self.totals[end] - self.totals[start]


@dataclass(frozen=True)
class WalletHistory:
    address: str
    walk: Walk

    @cached_property
    def trades(self) -> TradeRows:
        return self.walk.trade_rows()

    @cached_property
    def matching_trades(self) -> dict[str, TradeObservation]:
        return {
            key: row
            for key, row in self.trades.valid.items()
            if row.event.wallet_address.lower() == self.address
        }

    def anchor_age(self, anchor: TradeObservation) -> int | None:
        if (
            not self.walk.complete
            or self.trades.malformed
            or anchor.identity not in self.matching_trades
        ):
            return None
        return anchor.provider_timestamp - self.first_second

    @cached_property
    def first_second(self) -> int:
        return min(row.provider_timestamp for row in self.matching_trades.values())


@dataclass(frozen=True)
class Assessment:
    observation: TradeObservation
    age: int | None
    default: Decimal
    proxy: Decimal

    @property
    def new_wallet_flag(self) -> bool | None:
        if self.age is None:
            return None
        return self.proxy >= quantize_score_value(DEFAULT_ALERT_THRESHOLD)


class ReplayScoring:
    def __init__(self) -> None:
        self.size = SizeAnomalyDetector(MinimalMarket())
        self.scorer = RiskScorer()

    async def assess(self, row: TradeObservation, volume: Decimal, age: int | None) -> Assessment:
        trade = row.event
        size = (
            await self.size.evaluate(trade, evaluated_at=trade.timestamp, daily_volume=volume)
        ).signal
        default, _ = self.scorer.calculate_weighted_score(SignalBundle(trade, None, size))
        baseline = quantize_score_value(default)
        proxy = baseline
        if _wallet_eligible(row, age):
            proxy = two_group_score(
                UNKNOWN_AGE_CONFIDENCE,
                None if size is None else (size.confidence, size.is_niche_market),
            )
        return Assessment(row, age, baseline, proxy)


def _wallet_eligible(row: TradeObservation, age: int | None) -> bool:
    return (
        age is not None
        and age <= WALLET_MAX_AGE_SECONDS
        and row.event.notional_value >= DEFAULT_MIN_TRADE_SIZE
    )


@dataclass(frozen=True)
class WalletEvidence:
    first_second: int | None
    malformed_rows: int


def _wallet_evidence(folder: Path, wallet: str, anchor: TradeObservation) -> WalletEvidence:
    walk = Walk(folder, wallet_query(wallet, anchor)).load()
    history = WalletHistory(wallet, walk)
    age = history.anchor_age(anchor)
    first = None if age is None else anchor.provider_timestamp - age
    return WalletEvidence(first, history.trades.malformed)


@dataclass(frozen=True)
class MarketReplay:
    rows: list[Assessment]
    turnover: Decimal
    malformed_participants: int
    malformed_takers: int
    malformed_wallet_rows: int


async def replay(folder: Path, condition: str, start: int, end: int) -> list[Assessment]:
    return (await replay_market(folder, condition, start, end)).rows


async def replay_market(folder: Path, condition: str, start: int, end: int) -> MarketReplay:
    participants = Walk(folder, Query("condition", condition)).load()
    takers = Walk(folder, Query("condition", condition, taker_only=True)).load()
    if not participants.complete or not takers.complete:
        raise ValueError("replay requires both complete market walks")
    participant_trades, taker_trades = participants.trade_rows(), takers.trade_rows()
    rows = study_trades(participant_trades, start, end)
    volume = MarketVolume.from_trades(taker_trades)
    histories = {
        wallet: _wallet_evidence(folder, wallet, anchor)
        for wallet, anchor in wallet_anchors(rows).items()
    }
    scoring = ReplayScoring()
    assessments = [await _evaluate(row, histories, volume, scoring) for row in rows]
    return MarketReplay(
        assessments,
        volume.between(start, end),
        participant_trades.malformed,
        taker_trades.malformed,
        sum(history.malformed_rows for history in histories.values()),
    )


async def _evaluate(
    row: TradeObservation,
    histories: dict[str, WalletEvidence],
    volume: MarketVolume,
    scoring: ReplayScoring,
) -> Assessment:
    first = histories[row.event.wallet_address.lower()].first_second
    age = None if first is None else row.provider_timestamp - first
    return await scoring.assess(row, volume.before(row.provider_timestamp), age)


def publish_study(job: Study) -> None:
    import asyncio
    import json

    from polymarket_insider_tracker.ingestor.v2_page import V2SourceError
    from scripts.pit455.budget import CaptureStopped, Mode, ledger
    from scripts.pit455.protocol import load_merged_seal
    from scripts.pit455.report import study_report

    try:
        seal = load_merged_seal()
        with ledger(job.folder, seal.fingerprint, Mode.ESTIMATE) as budget:
            report = asyncio.run(study_report(job, seal))
            report["collection_attempts_used"] = budget.used()
        print(json.dumps(report))
    except OSError as exc:
        raise ValueError(f"could not read capture: {type(exc).__name__}") from None
    except (CaptureStopped, V2SourceError) as exc:
        raise ValueError(str(exc)) from None


def main() -> None:
    import logging

    from absl import flags

    from scripts.pit455 import cli

    logging.getLogger("polymarket_insider_tracker").setLevel(logging.ERROR)
    settings = cli.StudyFlags.define()
    flags.adopt_module_key_flags(cli)
    cli.run(settings, publish_study)


if __name__ == "__main__":
    main()
