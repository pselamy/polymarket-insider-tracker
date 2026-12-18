"""Admitted-tape Useful metrics for wash-ex / signed-flow early persist."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime, timedelta
from decimal import Decimal

from polymarket_insider_tracker.ingestor.archive.useful_market_counts import MarketCountFill

__all__ = [
    "admitted_volume",
    "buy_imbalance",
    "convention_kyle_lambda",
    "signed_flow_usdc",
    "window_fills",
]


def admitted_volume(fills: Sequence[MarketCountFill]) -> Decimal:
    total = Decimal(0)
    for fill in fills:
        total += _positive_notional(fill)
    return total


def buy_imbalance(fills: Sequence[MarketCountFill]) -> float | None:
    """Net BUY notional / total; convention uses API side on FP-once fills."""
    buy = Decimal(0)
    total = Decimal(0)
    for fill in fills:
        notional = _positive_notional(fill)
        total += notional
        buy += notional if _is_buy(fill) else Decimal(0)
    return _net_share(buy, total)


def convention_kyle_lambda(
    *,
    trade_price: Decimal | None,
    prior_price: Decimal | None,
    signed_flow_usdc: Decimal | None,
) -> float | None:
    """Crude trailing λ: outcome price move per $ signed flow (convention)."""
    if trade_price is None or prior_price is None:
        return None
    if signed_flow_usdc is None or signed_flow_usdc == 0:
        return None
    move = float(trade_price - prior_price)
    return move / float(signed_flow_usdc)


def signed_flow_usdc(fills: Sequence[MarketCountFill]) -> Decimal:
    """BUY +, SELL − on convention API side."""
    total = Decimal(0)
    for fill in fills:
        total += _signed_notional(fill)
    return total


def window_fills(
    fills: Sequence[MarketCountFill],
    trade_ts: datetime,
    window: timedelta,
) -> list[MarketCountFill]:
    start = trade_ts - window
    return [f for f in fills if start <= f.trade_ts < trade_ts]


def _positive_notional(fill: MarketCountFill) -> Decimal:
    if fill.notional_usdc is None or fill.notional_usdc <= 0:
        return Decimal(0)
    return fill.notional_usdc


def _is_buy(fill: MarketCountFill) -> bool:
    return str(fill.side or "").upper() == "BUY"


def _signed_notional(fill: MarketCountFill) -> Decimal:
    notional = _positive_notional(fill)
    if notional == 0:
        return Decimal(0)
    return notional if _is_buy(fill) else -notional


def _net_share(buy: Decimal, total: Decimal) -> float | None:
    if total <= 0:
        return None
    return float((buy - (total - buy)) / total)
