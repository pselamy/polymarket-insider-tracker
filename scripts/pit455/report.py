"""Publish comparable aggregates and shortened account rankings from offline pages."""

from __future__ import annotations

from collections import Counter, defaultdict
from dataclasses import dataclass
from decimal import Decimal
from functools import cached_property
from typing import TYPE_CHECKING

from polymarket_insider_tracker.detector.scorer import DEFAULT_ALERT_THRESHOLD, quantize_score_value
from scripts.pit455 import group
from scripts.pit455.protocol import (
    COMPARISON_LABEL,
    CONTROL_COUNT,
    STRIKE,
    STRIKE_SOURCE,
    UNCERTAINTY,
    period,
)
from scripts.pit455.replay import DISCLAIMER, Assessment, replay_market

if TYPE_CHECKING:
    from scripts.pit455.cli import Study
    from scripts.pit455.protocol import Market, Seal

DEFAULT_RESEARCH = Decimal("0.450")
WALLET_RESEARCH = Decimal("0.780")
NEAR_MISS_BAND = Decimal("0.050")
THRESHOLDS = (
    Decimal("0.400"),
    DEFAULT_RESEARCH,
    Decimal("0.730"),
    WALLET_RESEARCH,
    quantize_score_value(DEFAULT_ALERT_THRESHOLD),
)
PERIODS = ("all", "before", "uncertain", "after")
NUISANCE_LIMIT = 2


def _address(row: Assessment) -> str:
    return row.observation.event.wallet_address.lower()


def short_address(address: str) -> str:
    return f"{address[:8]}…{address[-4:]}"


@dataclass(frozen=True)
class Account:
    address: str
    default: Decimal
    proxy: Decimal
    age_unknown: bool

    @classmethod
    def from_rows(cls, address: str, rows: list[Assessment]) -> Account:
        return cls(
            address,
            max(row.default for row in rows),
            max(row.proxy for row in rows),
            any(row.age is None for row in rows),
        )


def _accounts(rows: list[Assessment]) -> list[Account]:
    by_wallet: dict[str, list[Assessment]] = defaultdict(list)
    for row in rows:
        by_wallet[_address(row)].append(row)
    return [Account.from_rows(address, fills) for address, fills in by_wallet.items()]


def _ranked(accounts: list[Account]) -> list[dict[str, object]]:
    baseline = sorted(accounts, key=lambda a: (-a.default, a.address))
    proxy = sorted(accounts, key=lambda a: (-a.proxy, a.address))
    ranks = {account.address: rank for rank, account in enumerate(baseline, 1)}
    return [
        {
            "account": short_address(account.address),
            "default_rank": ranks[account.address],
            "default_max": str(account.default),
            "wallet_proxy_rank": rank,
            "wallet_proxy_max_lower_bound": str(account.proxy),
            "wallet_age_known": None if account.age_unknown else True,
        }
        for rank, account in enumerate(proxy, 1)
    ]


@dataclass(frozen=True)
class Coverage:
    accounts: int
    trades: int
    unknown_age_accounts: int
    unknown_age_trades: int

    @classmethod
    def from_rows(cls, rows: list[Assessment], accounts: list[Account]) -> Coverage:
        return cls(
            len(accounts),
            len(rows),
            sum(account.age_unknown for account in accounts),
            sum(row.age is None for row in rows),
        )

    def rates(self, count: int) -> dict[str, float | None]:
        return {
            "per_1000_trades": round(1000 * count / self.trades, 6) if self.trades else None,
            "per_account": round(count / self.accounts, 6) if self.accounts else None,
        }

    def counts(self, matches: list[Assessment]) -> dict[str, int]:
        return {
            "flagged_accounts": len({_address(row) for row in matches}),
            "flagged_trades": len(matches),
            "unknown_age_accounts": self.unknown_age_accounts,
            "unknown_age_trades": self.unknown_age_trades,
        }

    def totals(self) -> dict[str, int]:
        return {
            "accounts": self.accounts,
            "known_age_accounts": self.accounts - self.unknown_age_accounts,
            "trades": self.trades,
            "unknown_age_accounts": self.unknown_age_accounts,
            "unknown_age_trades": self.unknown_age_trades,
        }


def _proxy_known(rows: list[Assessment]) -> list[Assessment]:
    return [row for row in rows if row.new_wallet_flag is not None]


def _thresholds(rows: list[Assessment], coverage: Coverage) -> dict[str, dict[str, dict[str, int]]]:
    known = _proxy_known(rows)
    return {
        str(threshold): _threshold_counts(rows, known, threshold, coverage)
        for threshold in THRESHOLDS
    }


def _threshold_counts(
    rows: list[Assessment], known: list[Assessment], threshold: Decimal, coverage: Coverage
) -> dict[str, dict[str, int]]:
    return {
        "default": coverage.counts([r for r in rows if r.default >= threshold]),
        "wallet_proxy": coverage.counts([r for r in known if r.proxy >= threshold]),
    }


def _near_misses(
    rows: list[Assessment], accounts: list[Account], coverage: Coverage
) -> dict[str, dict[str, int]]:
    return {
        "default": {
            "near_miss_accounts": sum(
                DEFAULT_RESEARCH - NEAR_MISS_BAND <= a.default < DEFAULT_RESEARCH for a in accounts
            ),
            "near_miss_trades": sum(
                DEFAULT_RESEARCH - NEAR_MISS_BAND <= r.default < DEFAULT_RESEARCH for r in rows
            ),
            "unknown_age_accounts": coverage.unknown_age_accounts,
            "unknown_age_trades": coverage.unknown_age_trades,
        },
        "wallet_proxy": {
            "near_miss_accounts": sum(
                WALLET_RESEARCH - NEAR_MISS_BAND <= a.proxy < WALLET_RESEARCH
                for a in accounts
                if not a.age_unknown
            ),
            "near_miss_trades": sum(
                WALLET_RESEARCH - NEAR_MISS_BAND <= r.proxy < WALLET_RESEARCH
                for r in _proxy_known(rows)
            ),
            "unknown_age_accounts": coverage.unknown_age_accounts,
            "unknown_age_trades": coverage.unknown_age_trades,
        },
    }


@dataclass(frozen=True)
class PeriodReport:
    rows: list[Assessment]
    group_episodes: Counter[str]
    market: Market

    def summary(self) -> dict[str, object]:
        accounts = _accounts(self.rows)
        coverage = Coverage.from_rows(self.rows, accounts)
        at_threshold = _thresholds(self.rows, coverage)
        near_misses = _near_misses(self.rows, accounts, coverage)
        return {
            "coverage": coverage.totals(),
            "ranked_accounts": _ranked(accounts),
            "at_threshold": at_threshold,
            "near_misses": near_misses,
            "rates": self._rates(coverage, at_threshold, near_misses),
            "group": {
                "yes_episodes": self.group_episodes["yes"],
                "no_episodes": self.group_episodes["no"],
                "unmapped_trades": sum(not group.mapped(row, self.market) for row in self.rows),
                "unknown_age_accounts": coverage.unknown_age_accounts,
                "unknown_age_trades": coverage.unknown_age_trades,
            },
        }

    def _rates(
        self,
        coverage: Coverage,
        thresholds: dict[str, dict[str, dict[str, int]]],
        near: dict[str, dict[str, int]],
    ) -> dict[str, object]:
        return {
            "at_threshold": {
                threshold: {
                    posture: coverage.rates(counts["flagged_trades"])
                    for posture, counts in postures.items()
                }
                for threshold, postures in thresholds.items()
            },
            "near_misses": {
                posture: coverage.rates(counts["near_miss_trades"])
                for posture, counts in near.items()
            },
            "group_episodes": {
                direction: coverage.rates(self.group_episodes[direction])
                for direction in ("yes", "no")
            },
        }


@dataclass(frozen=True)
class MarketReport:
    name: str
    label: str
    rows: list[Assessment]
    market: Market
    end: int
    turnover: Decimal = Decimal(0)
    malformed_participants: int = 0
    malformed_takers: int = 0
    malformed_wallet_rows: int = 0

    @cached_property
    def periods(self) -> dict[str, PeriodReport]:
        periods = {name: PeriodReport([], Counter(), self.market) for name in PERIODS}
        for row in self.rows:
            bucket = period(row.observation.provider_timestamp)
            periods[bucket].rows.append(row)
        for second, direction in group.episodes(self.rows, self.market):
            if second < self.end:
                periods[period(second)].group_episodes[direction] += 1
                periods["all"].group_episodes[direction] += 1
        periods["all"].rows.extend(self.rows)
        return periods

    def summary(self) -> dict[str, object]:
        return {
            "market": self.name,
            "classification": self.label,
            "observed_turnover_usd": str(self.turnover),
            "malformed_participant_rows": self.malformed_participants,
            "malformed_taker_rows": self.malformed_takers,
            "malformed_wallet_rows": self.malformed_wallet_rows,
            "periods": {name: section.summary() for name, section in self.periods.items()},
        }


@dataclass(frozen=True)
class ControlEvidence:
    default_flag: bool
    proxy_flag: bool
    group_flag: bool
    unknown_age: bool
    incomplete_group: bool
    incomplete_market: bool

    @classmethod
    def from_report(cls, control: MarketReport) -> ControlEvidence:
        unknown = any(row.age is None for row in control.rows)
        unmapped = any(not group.mapped(row, control.market) for row in control.rows)
        return cls(
            any(row.default >= DEFAULT_RESEARCH for row in control.rows),
            any(row.proxy >= WALLET_RESEARCH for row in _proxy_known(control.rows)),
            bool(control.periods["all"].group_episodes),
            unknown,
            unknown or unmapped,
            control.malformed_participants + control.malformed_takers > 0,
        )


def comparison_decision(controls: list[MarketReport]) -> dict[str, object]:
    if len(controls) != CONTROL_COUNT or any(c.label != COMPARISON_LABEL for c in controls):
        return {"status": "insufficient_controls"}
    return _nuisance_counts([ControlEvidence.from_report(report) for report in controls])


@dataclass(frozen=True)
class ComparisonCoverage:
    market_gaps: int
    wallet_gaps: int
    group_gaps: int

    @classmethod
    def from_controls(cls, controls: list[ControlEvidence]) -> ComparisonCoverage:
        return cls(
            sum(control.incomplete_market for control in controls),
            sum(control.unknown_age for control in controls),
            sum(control.incomplete_group for control in controls),
        )


def _nuisance_counts(controls: list[ControlEvidence]) -> dict[str, object]:
    baseline = sum(control.default_flag for control in controls)
    proxy = sum(control.proxy_flag for control in controls)
    episodes = sum(control.group_flag for control in controls)
    gaps = ComparisonCoverage.from_controls(controls)
    return {
        "status": (
            "partial_inputs" if gaps.market_gaps + gaps.group_gaps else "complete_market_walks"
        ),
        "control_markets": CONTROL_COUNT,
        "controls_with_unknown_age_accounts": gaps.wallet_gaps,
        "controls_with_incomplete_group_inputs": gaps.group_gaps,
        "default_research_flagged_controls": baseline,
        "wallet_proxy_research_flagged_controls": proxy,
        "group_flagged_controls": episodes,
        "nuisance_limit": NUISANCE_LIMIT,
        "default_research_exceeds_limit": _decision_value(baseline, gaps.market_gaps),
        "wallet_proxy_exceeds_limit_on_known_histories": _decision_value(
            proxy, gaps.market_gaps + gaps.wallet_gaps
        ),
        "group_exceeds_limit_on_observed_inputs": _decision_value(
            episodes, gaps.market_gaps + gaps.group_gaps
        ),
    }


def _decision_value(count: int, incomplete: int) -> bool | None:
    return None if incomplete else count >= NUISANCE_LIMIT


async def _market_report(job: Study, market: Market, name: str, label: str) -> MarketReport:
    observed = await replay_market(job.folder, market.condition, job.start, job.end)
    return MarketReport(
        name,
        label,
        observed.rows,
        market,
        job.end,
        observed.turnover,
        observed.malformed_participants,
        observed.malformed_takers,
        observed.malformed_wallet_rows,
    )


async def study_report(job: Study, seal: Seal) -> dict[str, object]:
    seal.authorize(job)
    target = await _market_report(job, seal.target, "cuba", "case")
    controls = [
        await _market_report(job, selection.market, f"comparison_{number}", selection.label)
        for number, selection in enumerate(seal.controls, 1)
    ]
    return {
        "disclaimer": DISCLAIMER,
        "score_ceilings": {"default": str(DEFAULT_RESEARCH), "wallet_proxy": str(WALLET_RESEARCH)},
        "production_threshold_note": (
            f"The production threshold of {THRESHOLDS[-1]} cannot be reached in this replay."
        ),
        "comparison_caveat": (
            "Market size can vary. Rates use observed participant fills and accounts. "
            "The mechanically drawn comparisons have no independent event labels."
        ),
        "wallet_coverage_caveat": (
            "Wallet and group figures describe observed inputs. Partial histories cannot establish absence."
        ),
        "group_caveat": group.GROUP_CAVEAT,
        "strike_reference_utc": STRIKE.isoformat(),
        "strike_uncertainty_minutes_each_side": int(UNCERTAINTY.total_seconds()) // 60,
        "strike_source": STRIKE_SOURCE,
        "markets": [market.summary() for market in [target, *controls]],
        "comparison": comparison_decision(controls),
    }
