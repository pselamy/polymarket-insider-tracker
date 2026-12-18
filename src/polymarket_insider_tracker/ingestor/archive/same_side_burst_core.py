"""Same-side window and burst Core producers (§6 tape-only)."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any

from polymarket_insider_tracker.ingestor.archive.core_bias import (
    EXPLAINED_BURST_NOT_FORMED,
    FIELD_OK,
    core_status_from_fields,
)
from polymarket_insider_tracker.ingestor.archive.core_order import (
    sorted_by_tape_order,
    tape_order_key,
)
from polymarket_insider_tracker.ingestor.archive.core_producers import ProducerResult
from polymarket_insider_tracker.ingestor.archive.single_trade_core import match_once_notionals

__all__ = [
    "BURST_MIN_WALLETS",
    "BURST_QUIET",
    "SameSideBurstInputs",
    "SameSideFill",
    "produce_same_side_burst_core",
]

BURST_QUIET = timedelta(hours=2)
BURST_MIN_WALLETS = 3
_WINDOWS = (
    ("same_side_wallets_5m", timedelta(minutes=5)),
    ("same_side_wallets_30m", timedelta(minutes=30)),
    ("same_side_wallets_2h", timedelta(hours=2)),
)


@dataclass(frozen=True)
class SameSideFill:
    trade_ts: datetime
    observation_id: str
    proxy_wallet: str
    notional_usdc: Decimal
    fill_fingerprint: str
    block_number: int | None = None
    log_index: int | None = None


@dataclass(frozen=True)
class SameSideBurstInputs:
    subject_wallet: str
    subject_observation_id: str
    subject_trade_ts: datetime
    matching_side_fills: Sequence[SameSideFill]


def produce_same_side_burst_core(inputs: SameSideBurstInputs) -> ProducerResult:
    """Materialize same-side window counts and burst fields."""
    normalized = _normalize_inputs(inputs)
    fills = sorted_by_tape_order(list(normalized.matching_side_fills))
    field_status: dict[str, str] = {}
    values: dict[str, Any] = {}
    for field_id, window in _WINDOWS:
        values[field_id] = _wallets_before(fills, normalized.subject_trade_ts, window)
        field_status[field_id] = FIELD_OK
    values["burst_notional_2h"] = _burst_notional(fills, normalized.subject_trade_ts)
    field_status["burst_notional_2h"] = FIELD_OK
    burst = _active_burst(fills, normalized)
    values.update(burst)
    burst_reason = _burst_field_status(burst)
    for key in ("burst_id", "is_burst_originator", "secs_after_burst_start"):
        field_status[key] = burst_reason
    status = core_status_from_fields(field_status)
    return ProducerResult(status=status, values=values, field_status=field_status)


def _burst_field_status(burst: dict[str, Any]) -> str:
    if burst.get("burst_id") is not None:
        return FIELD_OK
    return EXPLAINED_BURST_NOT_FORMED


def _normalize_inputs(inputs: SameSideBurstInputs) -> SameSideBurstInputs:
    """SQLite may return naive timestamps; compare only as UTC-aware."""
    return SameSideBurstInputs(
        subject_wallet=inputs.subject_wallet,
        subject_observation_id=inputs.subject_observation_id,
        subject_trade_ts=_as_utc(inputs.subject_trade_ts),
        matching_side_fills=tuple(_normalize_fill(fill) for fill in inputs.matching_side_fills),
    )


def _normalize_fill(fill: SameSideFill) -> SameSideFill:
    return SameSideFill(
        trade_ts=_as_utc(fill.trade_ts),
        observation_id=fill.observation_id,
        proxy_wallet=fill.proxy_wallet,
        notional_usdc=fill.notional_usdc,
        fill_fingerprint=fill.fill_fingerprint,
        block_number=fill.block_number,
        log_index=fill.log_index,
    )


def _as_utc(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


def _wallets_before(
    fills: Sequence[SameSideFill], subject_ts: datetime, window: timedelta
) -> int:
    start = subject_ts - window
    wallets: set[str] = set()
    for fill in fills:
        if fill.trade_ts <= start or fill.trade_ts >= subject_ts:
            continue
        wallets.add(fill.proxy_wallet)
    return len(wallets)


def _burst_notional(fills: Sequence[SameSideFill], subject_ts: datetime) -> Decimal | None:
    start = subject_ts - BURST_QUIET
    pairs: list[tuple[str, Decimal]] = []
    for fill in fills:
        if fill.trade_ts < start or fill.trade_ts > subject_ts:
            continue
        pairs.append((fill.fill_fingerprint, fill.notional_usdc))
    notionals = match_once_notionals(pairs)
    if not notionals:
        return None
    return sum(notionals, start=Decimal(0)).quantize(Decimal("0.000001"))


def _active_burst(
    fills: Sequence[SameSideFill], inputs: SameSideBurstInputs
) -> dict[str, Any]:
    empty = {"burst_id": None, "is_burst_originator": None, "secs_after_burst_start": None}
    segment = _segment_through_subject(fills, inputs.subject_trade_ts, inputs.subject_observation_id)
    origin = _burst_origin(segment)
    if origin is None:
        return empty
    secs = (inputs.subject_trade_ts - origin.trade_ts).total_seconds()
    is_origin = origin.observation_id == inputs.subject_observation_id
    return {
        "burst_id": origin.observation_id,
        "is_burst_originator": is_origin,
        "secs_after_burst_start": secs,
    }


def _segment_through_subject(
    fills: Sequence[SameSideFill], subject_ts: datetime, subject_obs: str
) -> list[SameSideFill]:
    upto = _fills_through_subject(fills, subject_ts, subject_obs)
    if not upto:
        return []
    return list(upto[_quiet_restart_index(upto) :])


def _fills_through_subject(
    fills: Sequence[SameSideFill], subject_ts: datetime, subject_obs: str
) -> list[SameSideFill]:
    subject_key = tape_order_key(
        SameSideFill(
            trade_ts=subject_ts,
            observation_id=subject_obs,
            proxy_wallet="",
            notional_usdc=Decimal(0),
            fill_fingerprint="",
        )
    )
    return [fill for fill in fills if tape_order_key(fill) <= subject_key]


def _quiet_restart_index(upto: Sequence[SameSideFill]) -> int:
    start_idx = 0
    for index in range(1, len(upto)):
        gap = upto[index].trade_ts - upto[index - 1].trade_ts
        if gap >= BURST_QUIET:
            start_idx = index
    return start_idx


def _burst_origin(segment: Sequence[SameSideFill]) -> SameSideFill | None:
    appeared: list[SameSideFill] = []
    seen: set[str] = set()
    for fill in segment:
        if fill.proxy_wallet in seen:
            continue
        seen.add(fill.proxy_wallet)
        appeared.append(fill)
        origin = _origin_from_appeared(appeared)
        if origin is not None:
            return origin
    return None


def _origin_from_appeared(appeared: Sequence[SameSideFill]) -> SameSideFill | None:
    if len(appeared) < BURST_MIN_WALLETS:
        return None
    last = len(appeared) - BURST_MIN_WALLETS + 1
    for start in range(last):
        first = appeared[start]
        third = appeared[start + BURST_MIN_WALLETS - 1]
        if third.trade_ts - first.trade_ts <= BURST_QUIET:
            return first
    return None
