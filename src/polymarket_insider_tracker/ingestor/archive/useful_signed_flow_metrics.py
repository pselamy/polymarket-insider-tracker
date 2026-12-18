"""Versioned λ / depth Useful formulas from admitted tape priors."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime, timedelta
from decimal import Decimal

from polymarket_insider_tracker.ingestor.archive.useful_market_counts import MarketCountFill
from polymarket_insider_tracker.ingestor.archive.useful_tape_metrics import (
    convention_kyle_lambda,
    signed_flow_usdc,
    window_fills,
)

__all__ = [
    "DEPTH_FORMULA_VERSION",
    "LAMBDA_PERCENTILE_FORMULA_VERSION",
    "lambda_percentile_v1",
    "size_over_implied_depth_v1",
]

LAMBDA_PERCENTILE_FORMULA_VERSION = "useful.lambda_pct.v1"
DEPTH_FORMULA_VERSION = "useful.depth.v1"

_WINDOW = timedelta(hours=1)
_HISTORY = timedelta(days=7)
_STEP = timedelta(hours=1)


def lambda_percentile_v1(
    *,
    trade_ts: datetime,
    trade_price: Decimal | None,
    market_priors: Sequence[MarketCountFill],
    subject_lambda: float | None,
) -> float | None:
    """Percentile of subject 1h λ among same-market trailing 1h windows."""
    if subject_lambda is None:
        return None
    history = _historical_lambdas(trade_ts=trade_ts, trade_price=trade_price, priors=market_priors)
    if not history:
        return None
    below = sum(1 for value in history if value <= subject_lambda)
    return below / len(history)


def size_over_implied_depth_v1(
    *, notional_usdc: Decimal | None, kyle_lambda: float | None
) -> float | None:
    """Notional × |λ| / 0.01 — dollars of flow for a 1¢ move (useful.depth.v1)."""
    if notional_usdc is None or notional_usdc <= 0 or kyle_lambda is None:
        return None
    abs_lambda = abs(kyle_lambda)
    if abs_lambda <= 0:
        return None
    return float(notional_usdc) * abs_lambda / 0.01


def _historical_lambdas(
    *,
    trade_ts: datetime,
    trade_price: Decimal | None,
    priors: Sequence[MarketCountFill],
) -> list[float]:
    start = trade_ts - _HISTORY
    out: list[float] = []
    cursor = trade_ts - _STEP
    while cursor > start:
        value = _window_lambda(cursor, priors, fallback_price=trade_price)
        if value is not None:
            out.append(value)
        cursor -= _STEP
    return out


def _window_lambda(
    end_ts: datetime, priors: Sequence[MarketCountFill], *, fallback_price: Decimal | None
) -> float | None:
    hour = window_fills(priors, end_ts, _WINDOW)
    if not hour:
        return None
    end_price = _latest_price(hour) or fallback_price
    prior_price = _earliest_price(hour)
    flow = signed_flow_usdc(hour)
    return convention_kyle_lambda(
        trade_price=end_price, prior_price=prior_price, signed_flow_usdc=flow
    )


def _latest_price(fills: Sequence[MarketCountFill]) -> Decimal | None:
    priced = [f for f in fills if f.price is not None]
    if not priced:
        return None
    return max(priced, key=lambda f: f.trade_ts).price


def _earliest_price(fills: Sequence[MarketCountFill]) -> Decimal | None:
    priced = [f for f in fills if f.price is not None]
    if not priced:
        return None
    return min(priced, key=lambda f: f.trade_ts).price
