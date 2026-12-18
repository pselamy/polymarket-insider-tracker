"""Lifetime/hydrate-adjacent Useful producers — persist values; gate readiness on hydrate hit."""

from __future__ import annotations

from datetime import datetime
from decimal import Decimal
from typing import Any

from polymarket_insider_tracker.ingestor.archive.core_bias import FIELD_OK
from polymarket_insider_tracker.ingestor.archive.core_producers import ProducerResult
from polymarket_insider_tracker.ingestor.archive.useful_readiness import useful_hydrate_ready

__all__ = ["produce_lifetime_useful"]


def produce_lifetime_useful(
    *,
    wallet_hydrate_status: str | None,
    lifetime_last_trade_ts: datetime | None = None,
    lifetime_volume_usdc: Decimal | None = None,
    trade_notional: Decimal | None = None,
    prior_trade_count: int | None = None,
) -> ProducerResult:
    """Write lifetime Useful fields; field_status reflects hydrate honesty."""
    gate = useful_hydrate_ready(wallet_hydrate_status=wallet_hydrate_status)
    hydrate_ok = gate.ready
    status_code = FIELD_OK if hydrate_ok else "gated_hydrate"
    is_first, first_status = _is_first_trade(hydrate_ok, prior_trade_count)
    share, share_status = _share_of_lifetime(hydrate_ok, trade_notional, lifetime_volume_usdc)
    values: dict[str, Any] = {
        "lifetime_last_trade_ts": lifetime_last_trade_ts.isoformat() if lifetime_last_trade_ts else None,
        "lifetime_is_first_trade": is_first,
        "lifetime_volume_usdc": str(lifetime_volume_usdc) if lifetime_volume_usdc is not None else None,
        "share_of_lifetime_volume": share,
        "lifetime_skill_pvalue": None,
        "lifetime_realized_pnl": None,
        "lifetime_roi": None,
        "lifetime_dormancy_days": None,
        "prior_category_win_rate": None,
        "prior_dormancy_after_win": None,
        "wallet_round_trip_share": None,
        "bot_cadence_score": None,
        "size_vs_wallet_median": None,
    }
    field_status = {
        "lifetime_last_trade_ts": status_code if lifetime_last_trade_ts is not None else "missing_lifetime_ts",
        "lifetime_is_first_trade": first_status,
        "lifetime_volume_usdc": status_code if lifetime_volume_usdc is not None else "missing_lifetime_volume",
        "share_of_lifetime_volume": share_status,
        "lifetime_skill_pvalue": "gated_hydrate",
        "lifetime_realized_pnl": "gated_hydrate",
        "lifetime_roi": "gated_hydrate",
        "lifetime_dormancy_days": "gated_hydrate",
        "prior_category_win_rate": "gated_hydrate",
        "prior_dormancy_after_win": "gated_hydrate",
        "wallet_round_trip_share": "gated_hydrate",
        "bot_cadence_score": "gated_hydrate",
        "size_vs_wallet_median": "gated_hydrate",
    }
    return ProducerResult(status="gated", values=values, field_status=field_status)


def _is_first_trade(
    hydrate_ok: bool, prior_trade_count: int | None
) -> tuple[bool | None, str]:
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
