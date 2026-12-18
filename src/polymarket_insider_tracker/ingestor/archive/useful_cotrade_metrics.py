"""Versioned tape co-trading score for Useful cluster sibling."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime, timedelta

from polymarket_insider_tracker.ingestor.archive.useful_market_counts import MarketCountFill

__all__ = ["COTRADE_FORMULA_VERSION", "co_trading_score_v1"]

COTRADE_FORMULA_VERSION = "useful.cotrade.v1"

_COTRADE_WINDOW = timedelta(minutes=10)


def co_trading_score_v1(
    *,
    trade_ts: datetime,
    proxy_wallet: str,
    market_priors: Sequence[MarketCountFill],
) -> float | None:
    """Distinct peer wallets in 10m / distinct peers in 24h on this market."""
    subject = proxy_wallet.lower()
    peers_10m = _peer_wallets(market_priors, trade_ts, _COTRADE_WINDOW, subject)
    peers_24h = _peer_wallets(market_priors, trade_ts, timedelta(hours=24), subject)
    if not peers_24h:
        return None
    return len(peers_10m) / len(peers_24h)


def _peer_wallets(
    fills: Sequence[MarketCountFill],
    trade_ts: datetime,
    window: timedelta,
    subject: str,
) -> set[str]:
    start = trade_ts - window
    out: set[str] = set()
    for fill in fills:
        _add_peer_if_in_window(out, fill, start=start, end=trade_ts, subject=subject)
    return out


def _add_peer_if_in_window(
    out: set[str],
    fill: MarketCountFill,
    *,
    start: datetime,
    end: datetime,
    subject: str,
) -> None:
    if not (start <= fill.trade_ts < end):
        return
    wallet = str(fill.proxy_wallet or "").lower()
    if wallet and wallet != subject:
        out.add(wallet)
