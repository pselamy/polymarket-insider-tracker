"""§6 tape sync-entry Useful: similar/exact size counts + wallet cross-market."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime, timedelta
from decimal import Decimal

from polymarket_insider_tracker.ingestor.archive.core_bias import FIELD_OK
from polymarket_insider_tracker.ingestor.archive.core_producers import ProducerResult
from polymarket_insider_tracker.ingestor.archive.useful_market_counts import MarketCountFill

__all__ = ["produce_sync_entry_useful"]

_SIMILAR_BAND = Decimal("0.10")
_NOTIONAL_QUANTUM = Decimal("0.01")
_WINDOWS: tuple[tuple[str, str, timedelta], ...] = (
    ("similar_size_count_5m", "exact_size_count_5m", timedelta(minutes=5)),
    ("similar_size_count_24h", "exact_size_count_24h", timedelta(hours=24)),
    ("similar_size_count_72h", "exact_size_count_72h", timedelta(hours=72)),
)


def produce_sync_entry_useful(
    *,
    trade_ts: datetime,
    side: str,
    notional_usdc: Decimal | None,
    market_priors: Sequence[MarketCountFill],
    subject_event_id: str | None,
    sibling_wallet_fills: Sequence[MarketCountFill] = (),
    cross_market_same_event: bool | None = None,
) -> ProducerResult:
    """Side-filter → fingerprint-once size counts; wallet-scoped cross-market."""
    values: dict[str, object] = {}
    field_status: dict[str, str] = {}
    _fill_size_counts(
        values,
        field_status,
        trade_ts=trade_ts,
        side=side,
        notional_usdc=notional_usdc,
        market_priors=market_priors,
    )
    cross, cross_status = _cross_market(
        side=side,
        subject_event_id=subject_event_id,
        sibling_wallet_fills=sibling_wallet_fills,
        cross_market_same_event=cross_market_same_event,
    )
    values["cross_market_same_event"] = cross
    field_status["cross_market_same_event"] = cross_status
    status = "ready" if all(code == FIELD_OK for code in field_status.values()) else "partial"
    return ProducerResult(status=status, values=values, field_status=field_status)


def _fill_size_counts(
    values: dict[str, object],
    field_status: dict[str, str],
    *,
    trade_ts: datetime,
    side: str,
    notional_usdc: Decimal | None,
    market_priors: Sequence[MarketCountFill],
) -> None:
    if notional_usdc is None or notional_usdc <= 0:
        for similar_key, exact_key, _window in _WINDOWS:
            values[similar_key] = None
            values[exact_key] = None
            field_status[similar_key] = "notional_missing"
            field_status[exact_key] = "notional_missing"
        return
    once = _fingerprint_once(_same_side(market_priors, side))
    subject_q = _quantize_notional(notional_usdc)
    assert subject_q is not None
    for similar_key, exact_key, window in _WINDOWS:
        windowed = _in_window(once, trade_ts, window)
        values[similar_key] = _count_similar(windowed, notional_usdc)
        values[exact_key] = _count_exact(windowed, subject_q)
        field_status[similar_key] = FIELD_OK
        field_status[exact_key] = FIELD_OK


def _same_side(fills: Sequence[MarketCountFill], side: str) -> list[MarketCountFill]:
    want = side.upper()
    return [f for f in fills if (f.side or "").upper() == want]


def _fingerprint_once(priors: Sequence[MarketCountFill]) -> list[MarketCountFill]:
    seen: set[str] = set()
    kept: list[MarketCountFill] = []
    for fill in priors:
        if _skip_strong_duplicate(fill, seen):
            continue
        kept.append(fill)
    return kept


def _skip_strong_duplicate(fill: MarketCountFill, seen: set[str]) -> bool:
    strength = fill.strength or "strong"
    fp = fill.fill_fingerprint
    if strength != "strong" or not fp:
        return False
    if fp in seen:
        return True
    seen.add(fp)
    return False


def _in_window(
    fills: Sequence[MarketCountFill], trade_ts: datetime, window: timedelta
) -> list[MarketCountFill]:
    start = trade_ts - window
    return [f for f in fills if start <= f.trade_ts < trade_ts]


def _count_similar(fills: Sequence[MarketCountFill], subject: Decimal) -> int:
    return sum(1 for f in fills if _is_similar(f.notional_usdc, subject))


def _is_similar(prior: Decimal | None, subject: Decimal) -> bool:
    if prior is None or prior <= 0:
        return False
    return abs(prior - subject) / subject <= _SIMILAR_BAND


def _count_exact(fills: Sequence[MarketCountFill], subject_q: Decimal) -> int:
    matched = 0
    for fill in fills:
        quantized = _quantize_notional(fill.notional_usdc)
        if quantized is not None and quantized == subject_q:
            matched += 1
    return matched


def _quantize_notional(value: Decimal | None) -> Decimal | None:
    if value is None:
        return None
    return value.quantize(_NOTIONAL_QUANTUM)


def _cross_market(
    *,
    side: str,
    subject_event_id: str | None,
    sibling_wallet_fills: Sequence[MarketCountFill],
    cross_market_same_event: bool | None,
) -> tuple[bool | None, str]:
    if not subject_event_id:
        return None, "event_map_missing"
    if cross_market_same_event is not None:
        return cross_market_same_event, FIELD_OK
    want = side.upper()
    hit = any((f.side or "").upper() == want for f in sibling_wallet_fills)
    return hit, FIELD_OK
