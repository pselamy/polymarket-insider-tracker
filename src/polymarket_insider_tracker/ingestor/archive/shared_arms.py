"""Shared enrichment-arm reuse by grain + tape pair-assist for counterparties."""

from __future__ import annotations

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from polymarket_insider_tracker.ingestor.archive.funding_sync import (
    funding_dim_blocks_reuse,
    funding_payload_current,
)
from polymarket_insider_tracker.ingestor.archive.wallet_hydrate import (
    hydrate_dim_blocks_reuse,
    hydrate_payload_current,
)
from polymarket_insider_tracker.storage.models import (
    ArchiveWalletModel,
    ProxyFundingModel,
    TradeModel,
)

__all__ = ["apply_tape_pair_assist", "load_shared_arm_reuse"]

# Do not reuse ``pending``: stub pending must be upgradeable when real runners land.
_FUNDING_REUSE = frozenset({"ok", "partial", "miss", "hit", "failed", "skipped_budget"})
_HYDRATE_REUSE = frozenset({"ok", "partial", "miss", "hit", "failed", "skipped_budget"})


async def load_shared_arm_reuse(session: AsyncSession, trade: TradeModel) -> dict[str, str]:
    """Reuse funding/hydrate by proxy. Receipt is not status-reused across legs.

    FR-017 still spends receipt RPC once per tx via ``CachingReceiptFetcher``; each
    observation decodes its own wallet/token fields from the cached receipt.

    Funding reuses the **latest dim status** (S-030), not a sibling trade stamp.
    Hydrate still reuses a sibling trade status when the latest dim allows it.
    """
    reuse: dict[str, str] = {}
    await _maybe_reuse_funding_from_dim(session, trade, reuse)
    await _maybe_reuse_arm(
        session,
        trade,
        reuse=reuse,
        arm="hydrate",
        allowed=_HYDRATE_REUSE,
        column="wallet_hydrate_status",
        allowed_dim=_hydrate_reuse_allowed,
    )
    return reuse


async def _maybe_reuse_funding_from_dim(
    session: AsyncSession, trade: TradeModel, reuse: dict[str, str]
) -> None:
    """Stamp funding from the latest reusable proxy_funding row (authoritative)."""
    row = await _latest_funding_dim(session, trade.proxy_wallet)
    if row is None or not funding_payload_current(row.payload):
        return
    if funding_dim_blocks_reuse(row, can_upgrade=True):
        return
    if row.funding_lookup_status in _FUNDING_REUSE:
        reuse["funding"] = row.funding_lookup_status


async def _maybe_reuse_arm(
    session: AsyncSession,
    trade: TradeModel,
    *,
    reuse: dict[str, str],
    arm: str,
    allowed: frozenset[str],
    column: str,
    allowed_dim,
) -> None:
    if not await allowed_dim(session, trade):
        return
    status = await _sibling_status(session, trade, column=column, allowed=allowed)
    if status is not None:
        reuse[arm] = status


async def _hydrate_reuse_allowed(session: AsyncSession, trade: TradeModel) -> bool:
    result = await session.execute(
        select(ArchiveWalletModel)
        .where(ArchiveWalletModel.proxy_wallet == trade.proxy_wallet)
        .order_by(ArchiveWalletModel.known_at.desc())
        .limit(1)
    )
    row = result.scalar_one_or_none()
    if row is None or not hydrate_payload_current(row.payload):
        return False
    return not hydrate_dim_blocks_reuse(row, can_upgrade=True)


async def _latest_funding_dim(session: AsyncSession, proxy_wallet: str) -> ProxyFundingModel | None:
    result = await session.execute(
        select(ProxyFundingModel)
        .where(ProxyFundingModel.proxy_wallet == proxy_wallet)
        .order_by(ProxyFundingModel.known_at.desc())
        .limit(1)
    )
    return result.scalar_one_or_none()


async def apply_tape_pair_assist(session: AsyncSession, trade: TradeModel) -> list[str]:
    """Set counterparty_wallets from same-tx tape legs (featured or not)."""
    result = await session.execute(
        select(TradeModel.proxy_wallet)
        .where(TradeModel.transaction_hash == trade.transaction_hash)
        .where(TradeModel.observation_id != trade.observation_id)
    )
    wallets = [row[0] for row in result.all() if row[0] and row[0] != trade.proxy_wallet]
    unique = sorted(set(wallets))
    if unique:
        trade.counterparty_wallets = unique
        await session.flush()
    return unique


async def _sibling_status(
    session: AsyncSession,
    trade: TradeModel,
    *,
    column: str,
    allowed: frozenset[str],
) -> str | None:
    col = getattr(TradeModel, column)
    result = await session.execute(
        select(col)
        .where(TradeModel.proxy_wallet == trade.proxy_wallet)
        .where(TradeModel.observation_id != trade.observation_id)
        .where(col.in_(allowed))
        .limit(1)
    )
    return result.scalar_one_or_none()
