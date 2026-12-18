"""Lifetime/hydrate-adjacent Useful producers — persist values; gate readiness on hydrate hit."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime
from decimal import Decimal
from typing import Any

from polymarket_insider_tracker.ingestor.archive.core_bias import FIELD_OK
from polymarket_insider_tracker.ingestor.archive.core_producers import ProducerResult
from polymarket_insider_tracker.ingestor.archive.useful_lifetime_metrics import (
    bot_cadence_score_v1,
    dormancy_days,
    lifetime_roi_v1,
    size_vs_wallet_median,
    skill_pvalue_v1,
    wallet_round_trip_share_v1,
)
from polymarket_insider_tracker.ingestor.archive.useful_market_counts import MarketCountFill
from polymarket_insider_tracker.ingestor.archive.useful_readiness import useful_hydrate_ready
from polymarket_insider_tracker.ingestor.archive.useful_wallet_size import ratio_to_median

__all__ = ["produce_lifetime_useful"]


def produce_lifetime_useful(
    *,
    wallet_hydrate_status: str | None,
    trade_ts: datetime | None = None,
    lifetime_last_trade_ts: datetime | None = None,
    lifetime_volume_usdc: Decimal | None = None,
    trade_notional: Decimal | None = None,
    prior_trade_count: int | None = None,
    lifetime_wins: int | None = None,
    lifetime_resolved_bets: int | None = None,
    lifetime_expected_wins: float | None = None,
    lifetime_realized_pnl: float | None = None,
    lifetime_cost_basis: float | None = None,
    archive_wallet_fills: Sequence[MarketCountFill] = (),
    wallet_median_notional: Decimal | None = None,
) -> ProducerResult:
    """Write lifetime Useful fields; field_status reflects hydrate honesty."""
    gate = useful_hydrate_ready(wallet_hydrate_status=wallet_hydrate_status)
    hydrate_ok = gate.ready
    values, field_status = _lifetime_payload(
        hydrate_ok=hydrate_ok,
        trade_ts=trade_ts,
        lifetime_last_trade_ts=lifetime_last_trade_ts,
        lifetime_volume_usdc=lifetime_volume_usdc,
        trade_notional=trade_notional,
        prior_trade_count=prior_trade_count,
        lifetime_wins=lifetime_wins,
        lifetime_resolved_bets=lifetime_resolved_bets,
        lifetime_expected_wins=lifetime_expected_wins,
        lifetime_realized_pnl=lifetime_realized_pnl,
        lifetime_cost_basis=lifetime_cost_basis,
        archive_wallet_fills=archive_wallet_fills,
        wallet_median_notional=wallet_median_notional,
    )
    return ProducerResult(status="gated", values=values, field_status=field_status)


def _lifetime_payload(
    *,
    hydrate_ok: bool,
    trade_ts: datetime | None,
    lifetime_last_trade_ts: datetime | None,
    lifetime_volume_usdc: Decimal | None,
    trade_notional: Decimal | None,
    prior_trade_count: int | None,
    lifetime_wins: int | None,
    lifetime_resolved_bets: int | None,
    lifetime_expected_wins: float | None,
    lifetime_realized_pnl: float | None,
    lifetime_cost_basis: float | None,
    archive_wallet_fills: Sequence[MarketCountFill],
    wallet_median_notional: Decimal | None,
) -> tuple[dict[str, Any], dict[str, str]]:
    status_code = FIELD_OK if hydrate_ok else "gated_hydrate"
    is_first, first_status = _is_first_trade(hydrate_ok, prior_trade_count)
    share, share_status = _share_of_lifetime(hydrate_ok, trade_notional, lifetime_volume_usdc)
    skill, skill_status = _skill(
        hydrate_ok, lifetime_wins, lifetime_resolved_bets, lifetime_expected_wins
    )
    pnl, pnl_status = _pnl(hydrate_ok, lifetime_realized_pnl)
    roi, roi_status = _roi(hydrate_ok, lifetime_realized_pnl, lifetime_cost_basis)
    dorm, dorm_status = _dormancy(hydrate_ok, trade_ts, lifetime_last_trade_ts)
    median_ratio, median_status = _median_ratio(
        hydrate_ok, trade_notional, archive_wallet_fills, wallet_median_notional
    )
    cadence, cadence_status = _cadence(hydrate_ok, archive_wallet_fills)
    round_trip, round_status = _round_trip(hydrate_ok, archive_wallet_fills)
    values: dict[str, Any] = {
        "lifetime_last_trade_ts": (
            lifetime_last_trade_ts.isoformat() if lifetime_last_trade_ts else None
        ),
        "lifetime_is_first_trade": is_first,
        "lifetime_volume_usdc": (
            str(lifetime_volume_usdc) if lifetime_volume_usdc is not None else None
        ),
        "share_of_lifetime_volume": share,
        "lifetime_skill_pvalue": skill,
        "lifetime_realized_pnl": pnl,
        "lifetime_roi": roi,
        "lifetime_dormancy_days": dorm,
        "prior_category_win_rate": None,
        "prior_dormancy_after_win": None,
        "wallet_round_trip_share": round_trip,
        "bot_cadence_score": cadence,
        "size_vs_wallet_median": median_ratio,
    }
    field_status = {
        "lifetime_last_trade_ts": (
            status_code if lifetime_last_trade_ts is not None else "missing_lifetime_ts"
        ),
        "lifetime_is_first_trade": first_status,
        "lifetime_volume_usdc": (
            status_code if lifetime_volume_usdc is not None else "missing_lifetime_volume"
        ),
        "share_of_lifetime_volume": share_status,
        "lifetime_skill_pvalue": skill_status,
        "lifetime_realized_pnl": pnl_status,
        "lifetime_roi": roi_status,
        "lifetime_dormancy_days": dorm_status,
        "prior_category_win_rate": "gated_hydrate",
        "prior_dormancy_after_win": "gated_hydrate",
        "wallet_round_trip_share": round_status,
        "bot_cadence_score": cadence_status,
        "size_vs_wallet_median": median_status,
    }
    return values, field_status


def _is_first_trade(hydrate_ok: bool, prior_trade_count: int | None) -> tuple[bool | None, str]:
    if not hydrate_ok:
        return None, "gated_hydrate"
    if prior_trade_count is None:
        return None, "prior_count_missing"
    return prior_trade_count == 0, FIELD_OK


def _share_of_lifetime(
    hydrate_ok: bool,
    trade_notional: Decimal | None,
    lifetime_volume: Decimal | None,
) -> tuple[float | None, str]:
    if not hydrate_ok:
        return None, "gated_hydrate"
    if trade_notional is None or lifetime_volume is None or lifetime_volume <= 0:
        return None, "lifetime_volume_missing"
    return float(trade_notional / lifetime_volume), FIELD_OK


def _skill(
    hydrate_ok: bool,
    wins: int | None,
    resolved: int | None,
    expected: float | None,
) -> tuple[float | None, str]:
    if not hydrate_ok:
        return None, "gated_hydrate"
    value = skill_pvalue_v1(wins=wins, resolved_bets=resolved, expected_wins=expected)
    if value is None:
        return None, "skill_inputs_missing"
    return value, FIELD_OK


def _pnl(hydrate_ok: bool, realized: float | None) -> tuple[float | None, str]:
    if not hydrate_ok:
        return None, "gated_hydrate"
    if realized is None:
        return None, "realized_pnl_missing"
    return realized, FIELD_OK


def _roi(hydrate_ok: bool, realized: float | None, cost: float | None) -> tuple[float | None, str]:
    if not hydrate_ok:
        return None, "gated_hydrate"
    value = lifetime_roi_v1(realized_pnl=realized, cost_basis=cost)
    if value is None:
        return None, "roi_inputs_missing"
    return value, FIELD_OK


def _dormancy(
    hydrate_ok: bool, trade_ts: datetime | None, last_ts: datetime | None
) -> tuple[float | None, str]:
    if not hydrate_ok:
        return None, "gated_hydrate"
    if trade_ts is None:
        return None, "trade_ts_missing"
    value = dormancy_days(trade_ts=trade_ts, last_trade_ts=last_ts)
    if value is None:
        return None, "missing_lifetime_ts"
    return value, FIELD_OK


def _median_ratio(
    hydrate_ok: bool,
    trade_notional: Decimal | None,
    fills: Sequence[MarketCountFill],
    wallet_median_notional: Decimal | None,
) -> tuple[float | None, str]:
    if not hydrate_ok:
        return None, "gated_hydrate"
    if wallet_median_notional is not None:
        value = ratio_to_median(trade_notional, wallet_median_notional)
    else:
        value = size_vs_wallet_median(trade_notional=trade_notional, prior_fills=fills)
    if value is None:
        return None, "wallet_median_missing"
    return value, FIELD_OK


def _cadence(hydrate_ok: bool, fills: Sequence[MarketCountFill]) -> tuple[float | None, str]:
    if not hydrate_ok:
        return None, "gated_hydrate"
    value = bot_cadence_score_v1(fills)
    if value is None:
        return None, "cadence_inputs_missing"
    return value, FIELD_OK


def _round_trip(hydrate_ok: bool, fills: Sequence[MarketCountFill]) -> tuple[float | None, str]:
    if not hydrate_ok:
        return None, "gated_hydrate"
    value = wallet_round_trip_share_v1(fills)
    if value is None:
        return None, "round_trip_inputs_missing"
    return value, FIELD_OK
