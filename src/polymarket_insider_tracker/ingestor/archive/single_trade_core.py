"""Single-trade Core producers (prob, payoff, size vs volume, deadline secs)."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from typing import Any

from polymarket_insider_tracker.ingestor.archive.core_bias import (
    BIAS_BUY_SIDE_EXPOSURE_PROXY,
    BIAS_WASH_DENOMINATOR,
    EXPLAINED_VOLUME_WINDOW_EMPTY,
    FIELD_OK,
    core_status_from_fields,
)
from polymarket_insider_tracker.ingestor.archive.core_producers import ProducerResult

__all__ = [
    "SingleTradeCoreInputs",
    "compare_core_fields",
    "match_once_notionals",
    "produce_single_trade_core",
    "stringify_core_fields",
]

_PROB_FIELDS = ("bet_outcome_prob", "payoff_multiple", "max_profit_usdc")


@dataclass(frozen=True)
class SingleTradeCoreInputs:
    price: Decimal
    size_shares: Decimal
    notional_usdc: Decimal
    exposure_increases: bool
    trade_ts: datetime
    end_date: datetime | None
    market_volume_fp_once: Decimal | None
    wash_cleaned_denominator: bool = False


def match_once_notionals(rows: Sequence[tuple[str, Decimal]]) -> list[Decimal]:
    """One notional per fill_fingerprint (maker+taker share a key → once)."""
    seen: set[str] = set()
    values: list[Decimal] = []
    for fingerprint, notional in rows:
        if fingerprint in seen:
            continue
        seen.add(fingerprint)
        values.append(notional)
    return values


def stringify_core_fields(values: Mapping[str, Any]) -> dict[str, str | None]:
    """Normalize Core field values the same way trade_features JSON stores them."""
    out: dict[str, str | None] = {}
    for key, value in values.items():
        if value is None:
            out[key] = None
        elif isinstance(value, Decimal):
            out[key] = str(value)
        else:
            out[key] = str(value)
    return out


def compare_core_fields(
    expected: Mapping[str, Any],
    observed: Mapping[str, Any],
) -> list[str]:
    """Return field names that differ after string normalization."""
    left = stringify_core_fields(expected)
    right = stringify_core_fields(observed)
    keys = sorted(set(left) | set(right))
    return [key for key in keys if left.get(key) != right.get(key)]


def produce_single_trade_core(inputs: SingleTradeCoreInputs) -> ProducerResult:
    """Materialize single-trade Core fields; reject wash-cleaned volume (FR-011)."""
    if inputs.wash_cleaned_denominator:
        return _wash_reject()
    field_status: dict[str, str] = {}
    bet_prob = _bet_prob(inputs, field_status)
    values: dict[str, Decimal | float | None] = {
        "bet_outcome_prob": bet_prob,
        "payoff_multiple": _payoff(bet_prob),
        "max_profit_usdc": _max_profit(inputs, bet_prob),
        "size_vs_volume_24h": _size_vs_volume(inputs),
        "secs_to_deadline": _secs_to_deadline(inputs),
    }
    # size_vs_market_median_24h retired in b.v15 — not meaningful under featuring notional gate.
    field_status["size_vs_volume_24h"] = _size_vs_volume_status(values["size_vs_volume_24h"])
    field_status["secs_to_deadline"] = FIELD_OK
    status = core_status_from_fields(field_status)
    return ProducerResult(status=status, values=values, field_status=field_status)


def _wash_reject() -> ProducerResult:
    empty = _empty_fields()
    field_status = dict.fromkeys(empty, BIAS_WASH_DENOMINATOR)
    return ProducerResult(
        status=BIAS_WASH_DENOMINATOR,
        values=empty,
        field_status=field_status,
    )


def _empty_fields() -> dict[str, None]:
    return {
        "bet_outcome_prob": None,
        "payoff_multiple": None,
        "max_profit_usdc": None,
        "size_vs_volume_24h": None,
        "secs_to_deadline": None,
    }


def _bet_prob(inputs: SingleTradeCoreInputs, field_status: dict[str, str]) -> Decimal | None:
    if not inputs.exposure_increases:
        for key in _PROB_FIELDS:
            field_status[key] = BIAS_BUY_SIDE_EXPOSURE_PROXY
        return None
    for key in _PROB_FIELDS:
        field_status[key] = FIELD_OK
    return inputs.price


def _payoff(prob: Decimal | None) -> Decimal | None:
    if prob is None or prob <= 0:
        return None
    return (Decimal(1) / prob).quantize(Decimal("0.000001"))


def _max_profit(inputs: SingleTradeCoreInputs, prob: Decimal | None) -> Decimal | None:
    if prob is None:
        return None
    return (inputs.size_shares * (Decimal(1) - inputs.price)).quantize(Decimal("0.000001"))


def _size_vs_volume(inputs: SingleTradeCoreInputs) -> Decimal | None:
    volume = inputs.market_volume_fp_once
    if volume is None or volume <= 0:
        return None
    return (inputs.notional_usdc / volume).quantize(Decimal("0.000001"))


def _size_vs_volume_status(value: Decimal | None) -> str:
    # Empty / missing FP-once 24h volume is a sparse null, not analysis-safe ok (soak13).
    return FIELD_OK if value is not None else EXPLAINED_VOLUME_WINDOW_EMPTY


def _secs_to_deadline(inputs: SingleTradeCoreInputs) -> float | None:
    if inputs.end_date is None:
        return None
    return (inputs.end_date - inputs.trade_ts).total_seconds()
