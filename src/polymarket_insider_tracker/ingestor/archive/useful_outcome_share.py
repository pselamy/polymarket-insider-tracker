"""Outcome-scoped same-side share aggregates (uncapped 7d admitted tape)."""

from __future__ import annotations

from datetime import timedelta
from decimal import Decimal

from sqlalchemy import case, func, select
from sqlalchemy.ext.asyncio import AsyncSession

from polymarket_insider_tracker.ingestor.archive.core_bias import FIELD_OK
from polymarket_insider_tracker.storage.models import TradeModel

__all__ = ["OUTCOME_SHARE_WINDOW", "load_outcome_side_share_priors", "share_from_priors"]

OUTCOME_SHARE_WINDOW = timedelta(days=7)


async def load_outcome_side_share_priors(
    session: AsyncSession,
    *,
    token_id: str,
    side: str,
    proxy_wallet: str,
    trade_ts: object,
) -> tuple[Decimal, Decimal]:
    """Sum same-side outcome notionals in [trade_ts-7d, trade_ts) with no row cap."""
    start = trade_ts - OUTCOME_SHARE_WINDOW  # type: ignore[operator]
    wallet_sum = func.coalesce(
        func.sum(case((TradeModel.proxy_wallet == proxy_wallet, TradeModel.notional_usdc))),
        0,
    )
    stmt = (
        select(func.coalesce(func.sum(TradeModel.notional_usdc), 0), wallet_sum)
        .where(TradeModel.token_id == token_id)
        .where(TradeModel.side == side)
        .where(TradeModel.trade_ts >= start)
        .where(TradeModel.trade_ts < trade_ts)
        .where(TradeModel.notional_usdc.is_not(None))
    )
    side_total, wallet_total = (await session.execute(stmt)).one()
    return Decimal(str(side_total)), Decimal(str(wallet_total))


def share_from_priors(
    notional: Decimal | None,
    *,
    outcome_side_prior: Decimal,
    wallet_side_prior: Decimal,
) -> tuple[float | None, str]:
    """Wallet share of outcome same-side volume including subject (∈ (0, 1])."""
    if notional is None or notional <= 0:
        return None, "notional_missing"
    denom = outcome_side_prior + notional
    return float((wallet_side_prior + notional) / denom), FIELD_OK
