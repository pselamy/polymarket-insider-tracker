"""Simple market-count Useful producers (trades_10m/_1h, unique_traders_24h, size_zscore)."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime, timedelta
from decimal import Decimal
from math import log, sqrt

from polymarket_insider_tracker.ingestor.archive.core_bias import FIELD_OK
from polymarket_insider_tracker.ingestor.archive.core_producers import ProducerResult

__all__ = ["produce_market_count_useful", "MarketCountFill"]


class MarketCountFill:
    """Minimal prior-fill view for window counts."""

    __slots__ = (
        "trade_ts",
        "proxy_wallet",
        "notional_usdc",
        "fill_fingerprint",
        "strength",
        "side",
        "price",
    )

    def __init__(
        self,
        *,
        trade_ts: datetime,
        proxy_wallet: str,
        notional_usdc: Decimal | None,
        fill_fingerprint: str | None,
        strength: str | None = "strong",
        side: str | None = None,
        price: Decimal | None = None,
    ) -> None:
        self.trade_ts = trade_ts
        self.proxy_wallet = proxy_wallet
        self.notional_usdc = notional_usdc
        self.fill_fingerprint = fill_fingerprint
        self.strength = strength
        self.side = side
        self.price = price


def produce_market_count_useful(
    *,
    trade_ts: datetime,
    notional_usdc: Decimal | None,
    priors: Sequence[MarketCountFill],
) -> ProducerResult:
    """Fingerprint-once counts for 10m/1h/24h windows + optional size z-score."""
    once = _fingerprint_once(priors)
    t10 = _count_in_window(once, trade_ts, timedelta(minutes=10))
    t1h = _count_in_window(once, trade_ts, timedelta(hours=1))
    uniq = _unique_traders(once, trade_ts, timedelta(hours=24))
    zscore, z_status = _size_zscore(notional_usdc, once, trade_ts)
    values = {
        "trades_10m": t10,
        "trades_1h": t1h,
        "unique_traders_24h": uniq,
        "size_zscore_market": zscore,
    }
    field_status = {
        "trades_10m": FIELD_OK,
        "trades_1h": FIELD_OK,
        "unique_traders_24h": FIELD_OK,
        "size_zscore_market": z_status,
    }
    status = "ready" if z_status == FIELD_OK else "partial"
    return ProducerResult(status=status, values=values, field_status=field_status)


def _fingerprint_once(priors: Sequence[MarketCountFill]) -> list[MarketCountFill]:
    """Match-once: keep first row per strong fingerprint; keep weak/missing as-is."""
    seen_strong: set[str] = set()
    kept: list[MarketCountFill] = []
    for fill in priors:
        if _skip_strong_duplicate(fill, seen_strong):
            continue
        kept.append(fill)
    return kept


def _skip_strong_duplicate(fill: MarketCountFill, seen_strong: set[str]) -> bool:
    strength = fill.strength or "strong"
    fp = fill.fill_fingerprint
    if strength != "strong" or not fp:
        return False
    if fp in seen_strong:
        return True
    seen_strong.add(fp)
    return False


def _count_in_window(
    fills: Sequence[MarketCountFill], trade_ts: datetime, window: timedelta
) -> int:
    start = trade_ts - window
    return sum(1 for fill in fills if start <= fill.trade_ts < trade_ts)


def _unique_traders(
    fills: Sequence[MarketCountFill], trade_ts: datetime, window: timedelta
) -> int:
    start = trade_ts - window
    wallets = {
        fill.proxy_wallet
        for fill in fills
        if start <= fill.trade_ts < trade_ts and fill.proxy_wallet
    }
    return len(wallets)


def _size_zscore(
    notional: Decimal | None,
    fills: Sequence[MarketCountFill],
    trade_ts: datetime,
) -> tuple[float | None, str]:
    if notional is None or notional <= 0:
        return None, "notional_missing"
    logs = _log_notionals(fills, trade_ts - timedelta(days=7), trade_ts)
    return _z_from_logs(float(notional), logs)


def _log_notionals(
    fills: Sequence[MarketCountFill], start: datetime, end: datetime
) -> list[float]:
    out: list[float] = []
    for fill in fills:
        if not _in_window_positive(fill, start, end):
            continue
        assert fill.notional_usdc is not None
        out.append(log(float(fill.notional_usdc)))
    return out


def _in_window_positive(fill: MarketCountFill, start: datetime, end: datetime) -> bool:
    if fill.notional_usdc is None or fill.notional_usdc <= 0:
        return False
    return start <= fill.trade_ts < end


def _z_from_logs(value: float, logs: list[float]) -> tuple[float | None, str]:
    if len(logs) < 2:
        return None, "size_history_thin"
    mean = sum(logs) / len(logs)
    var = sum((x - mean) ** 2 for x in logs) / (len(logs) - 1)
    if var <= 0:
        return None, "size_history_thin"
    return (log(value) - mean) / sqrt(var), FIELD_OK
