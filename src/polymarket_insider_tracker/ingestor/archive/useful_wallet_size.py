"""Wallet prior size helpers for Useful lifetime fields."""

from __future__ import annotations

from datetime import datetime
from decimal import Decimal
from statistics import median

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from polymarket_insider_tracker.storage.models import TradeModel

__all__ = ["load_wallet_prior_median_notional", "ratio_to_median"]


async def load_wallet_prior_median_notional(
    session: AsyncSession,
    *,
    proxy_wallet: str,
    trade_ts: datetime | None,
) -> Decimal | None:
    """Median of all prior positive notionals for this wallet (no row cap)."""
    if not proxy_wallet or trade_ts is None:
        return None
    rows = (
        await session.execute(
            select(TradeModel.notional_usdc)
            .where(TradeModel.proxy_wallet == proxy_wallet)
            .where(TradeModel.trade_ts < trade_ts)
            .where(TradeModel.notional_usdc.is_not(None))
            .where(TradeModel.notional_usdc > 0)
        )
    ).scalars().all()
    values = [Decimal(str(n)) for n in rows if n is not None]
    if not values:
        return None
    return Decimal(str(median(values)))


def ratio_to_median(trade_notional: Decimal | None, prior_median: Decimal | None) -> float | None:
    if trade_notional is None or trade_notional <= 0:
        return None
    if prior_median is None or prior_median <= 0:
        return None
    return float(trade_notional / prior_median)
