"""Build Useful producer inputs from a trade row for snapshot materialization."""

from __future__ import annotations

from datetime import datetime
from typing import Any

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from polymarket_insider_tracker.ingestor.archive.funding_cluster_query import (
    payload_first_funder,
)
from polymarket_insider_tracker.ingestor.archive.funding_transfer import (
    funding_payload_has_protocol_funder,
)
from polymarket_insider_tracker.ingestor.archive.useful_producers import (
    UsefulBuildInputs,
    build_useful_producer_result,
)
from polymarket_insider_tracker.storage.models import ProxyFundingModel, TradeModel
from polymarket_insider_tracker.storage.repos import MarketsRepository

__all__ = ["build_useful_producer_result_for_trade"]


async def build_useful_producer_result_for_trade(
    session: AsyncSession, trade: TradeModel
) -> Any:
    """Async Useful snapshot builder (same pass as Core materialize)."""
    market_open = await _market_open_ts(session, trade)
    exact, protocol_only = await _funding_flags(session, trade.proxy_wallet)
    inputs = UsefulBuildInputs(
        trade_ts=trade.trade_ts,
        side=str(trade.side or ""),
        proxy_wallet=str(trade.proxy_wallet or ""),
        notional_usdc=trade.notional_usdc,
        price=trade.price,
        market_open_ts=market_open,
        receipt_status=trade.receipt_status,
        fills_in_tx=None,
        wallet_hydrate_status=trade.wallet_hydrate_status,
        exact_external_funder=exact,
        protocol_only_inbound=protocol_only,
        owner_address=None,
        signed_flow_kpi_published=False,
        wash_exclusions_complete=False,
        market_count_priors=(),
        tape_peer_priors=(),
        wallet_priors=(),
    )
    return build_useful_producer_result(inputs)


async def _market_open_ts(session: AsyncSession, trade: TradeModel) -> datetime | None:
    row = await MarketsRepository(session).latest_at_or_before(
        trade.condition_id, trade.trade_ts
    )
    if row is None:
        return None
    raw = getattr(row, "raw_market_json", None)
    if not isinstance(raw, dict):
        return None
    for key in ("createdAt", "created_at", "startDate", "start_date"):
        parsed = _parse_ts(raw.get(key))
        if parsed is not None:
            return parsed
    return None


def _parse_ts(value: object) -> datetime | None:
    if isinstance(value, datetime):
        return value
    if not isinstance(value, str) or not value:
        return None
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None


async def _funding_flags(session: AsyncSession, proxy_wallet: str) -> tuple[bool, bool]:
    row = await _latest_funding(session, proxy_wallet)
    if row is None:
        return False, False
    protocol_only = funding_payload_has_protocol_funder(row.payload)
    funder = payload_first_funder(row.payload)
    exact = funder is not None and not protocol_only
    return exact, protocol_only


async def _latest_funding(
    session: AsyncSession, proxy_wallet: str
) -> ProxyFundingModel | None:
    stmt = (
        select(ProxyFundingModel)
        .where(ProxyFundingModel.proxy_wallet == proxy_wallet)
        .order_by(ProxyFundingModel.known_at.desc())
        .limit(1)
    )
    return (await session.execute(stmt)).scalars().first()
