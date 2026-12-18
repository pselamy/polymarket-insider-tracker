"""Versioned lifetime Useful formulas (hydrate + archive priors)."""

from __future__ import annotations

import math
from collections.abc import Sequence
from datetime import datetime, timedelta
from decimal import Decimal
from statistics import median, pstdev

from polymarket_insider_tracker.ingestor.archive.useful_market_counts import MarketCountFill

__all__ = [
    "BOT_CADENCE_FORMULA_VERSION",
    "ROUND_TRIP_FORMULA_VERSION",
    "SKILL_PVALUE_FORMULA_VERSION",
    "bot_cadence_score_v1",
    "dormancy_days",
    "lifetime_roi_v1",
    "skill_pvalue_v1",
    "size_vs_wallet_median",
    "wallet_round_trip_share_v1",
]

SKILL_PVALUE_FORMULA_VERSION = "useful.skill.v1"
BOT_CADENCE_FORMULA_VERSION = "useful.bot_cadence.v2"
ROUND_TRIP_FORMULA_VERSION = "useful.round_trip.v2"

_ROUND_TRIP_WINDOW = timedelta(minutes=10)
_NEAR_FLAT = Decimal("0.05")


def dormancy_days(*, trade_ts: datetime, last_trade_ts: datetime | None) -> float | None:
    if last_trade_ts is None or last_trade_ts >= trade_ts:
        return None
    return (trade_ts - last_trade_ts).total_seconds() / 86_400.0


def size_vs_wallet_median(
    *, trade_notional: Decimal | None, prior_fills: Sequence[MarketCountFill]
) -> float | None:
    if trade_notional is None or trade_notional <= 0:
        return None
    return _ratio_to_median(float(trade_notional), _prior_sizes(prior_fills))


def bot_cadence_score_v1(prior_fills: Sequence[MarketCountFill]) -> float | None:
    """1 / (1 + CV of inter-arrival seconds) over newest-500 prior fills (v2)."""
    gaps = _positive_gaps(sorted(f.trade_ts for f in prior_fills))
    if len(gaps) < 2:
        return None
    return _regularity_from_gaps(gaps)


def skill_pvalue_v1(
    *, wins: int | None, resolved_bets: int | None, expected_wins: float | None
) -> float | None:
    """One-sided normal approx P(X >= wins) under mean=expected_wins (useful.skill.v1)."""
    if wins is None or resolved_bets is None or expected_wins is None:
        return None
    if resolved_bets < 1 or expected_wins <= 0 or wins < 0:
        return None
    return _normal_right_tail(wins=wins, expected=expected_wins, resolved=resolved_bets)


def lifetime_roi_v1(*, realized_pnl: float | None, cost_basis: float | None) -> float | None:
    if realized_pnl is None or cost_basis is None or cost_basis <= 0:
        return None
    return realized_pnl / cost_basis


def wallet_round_trip_share_v1(prior_fills: Sequence[MarketCountFill]) -> float | None:
    """Share of newest-500 prior notional in near-flat opposite-side pairs within 10m (v2)."""
    total = _positive_notional_sum(prior_fills)
    if total <= 0:
        return None
    return float(_matched_round_trip_notional(prior_fills) / total)


def _ratio_to_median(notional: float, sizes: list[float]) -> float | None:
    if not sizes:
        return None
    mid = float(median(sizes))
    if mid <= 0:
        return None
    return notional / mid


def _prior_sizes(prior_fills: Sequence[MarketCountFill]) -> list[float]:
    return [float(f.notional_usdc) for f in prior_fills if _positive(f.notional_usdc)]


def _positive_gaps(stamps: list[datetime]) -> list[float]:
    if len(stamps) < 3:
        return []
    gaps = [(b - a).total_seconds() for a, b in zip(stamps, stamps[1:], strict=False)]
    return [g for g in gaps if g > 0]


def _regularity_from_gaps(gaps: list[float]) -> float | None:
    mean = sum(gaps) / len(gaps)
    if mean <= 0:
        return None
    return 1.0 / (1.0 + pstdev(gaps) / mean)


def _normal_right_tail(*, wins: int, expected: float, resolved: int) -> float:
    # Continuity-corrected z for right-tail under Poisson/binomial mean.
    variance = max(expected * (1.0 - min(0.99, expected / resolved)), 1e-9)
    z = (wins - 0.5 - expected) / math.sqrt(variance)
    return 0.5 * math.erfc(z / math.sqrt(2.0))


def _positive_notional_sum(fills: Sequence[MarketCountFill]) -> Decimal:
    total = Decimal(0)
    for fill in fills:
        if _positive(fill.notional_usdc):
            total += fill.notional_usdc or Decimal(0)
    return total


def _matched_round_trip_notional(fills: Sequence[MarketCountFill]) -> Decimal:
    ordered = sorted(fills, key=lambda f: f.trade_ts)
    matched = Decimal(0)
    used: set[int] = set()
    for i, subject in enumerate(ordered):
        pair = _pair_for_index(ordered, i, subject, used)
        if pair is None:
            continue
        j, amount = pair
        used.add(i)
        used.add(j)
        matched += amount * 2
    return matched


def _pair_for_index(
    fills: Sequence[MarketCountFill],
    index: int,
    subject: MarketCountFill,
    used: set[int],
) -> tuple[int, Decimal] | None:
    if index in used or not _positive(subject.notional_usdc):
        return None
    return _scan_pair_window(fills, index, subject, used)


def _scan_pair_window(
    fills: Sequence[MarketCountFill],
    index: int,
    subject: MarketCountFill,
    used: set[int],
) -> tuple[int, Decimal] | None:
    side = str(subject.side or "").upper()
    for j in range(index + 1, len(fills)):
        amount = _pair_amount_if_match(fills, subject, side, j, used)
        if amount is not None:
            return j, amount
        if fills[j].trade_ts - subject.trade_ts > _ROUND_TRIP_WINDOW:
            return None
    return None


def _pair_amount_if_match(
    fills: Sequence[MarketCountFill],
    subject: MarketCountFill,
    side: str,
    j: int,
    used: set[int],
) -> Decimal | None:
    if j in used:
        return None
    other = fills[j]
    if other.trade_ts - subject.trade_ts > _ROUND_TRIP_WINDOW:
        return None
    if not _opposite_sides(side, str(other.side or "").upper()):
        return None
    return _near_flat_overlap(subject.notional_usdc, other.notional_usdc)


def _opposite_sides(a: str, b: str) -> bool:
    return {a, b} == {"BUY", "SELL"}


def _near_flat_overlap(a: Decimal | None, b: Decimal | None) -> Decimal | None:
    if not _positive(a) or not _positive(b):
        return None
    assert a is not None and b is not None
    lo = min(a, b)
    hi = max(a, b)
    if (hi - lo) / hi > _NEAR_FLAT:
        return None
    return lo


def _positive(value: Decimal | None) -> bool:
    return value is not None and value > 0
