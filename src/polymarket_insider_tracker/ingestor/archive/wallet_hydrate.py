"""Lifetime hydrate arm and versioned wallets writes."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from datetime import UTC, datetime

from sqlalchemy import select

from polymarket_insider_tracker.ingestor.archive.enrichment import ArmContext
from polymarket_insider_tracker.ingestor.archive.wallet_hydrate_fetch import (
    HydrateWalkResult,
    walk_lifetime_hydrate,
)
from polymarket_insider_tracker.storage.models import ArchiveWalletModel

__all__ = [
    "HydrateWalkRunner",
    "hydrate_dim_blocks_reuse",
    "hydrate_payload_current",
    "hydrate_payload_truncated",
    "is_stub_hydrate_payload",
    "lifetime_is_first_trade_value",
    "require_hydrate_status",
    "run_hydrate_arm",
]

_STUB_SOURCE = "data_api_stub"
_HIT_STATUSES = frozenset({"hit", "partial", "miss", "failed"})
_CURRENT_PAYLOAD_KEYS = frozenset(
    {"trade_count", "market_count", "first_trade_ts", "resolved_bets", "closed_sort"}
)

HydrateWalkRunner = Callable[[ArmContext], Awaitable[HydrateWalkResult]]


def lifetime_is_first_trade_value(*, complete: bool, empty_walk: bool) -> bool | None:
    """True on complete empty walk, False on complete non-empty walk, else null."""
    if not complete:
        return None
    return empty_walk


def require_hydrate_status(status: str | None) -> str:
    """Analysis must stratify by wallet_hydrate_status; reject silent hybrids."""
    if status is None or status == "":
        raise ValueError("wallet_hydrate_status required for hydrate/archive hybrid analysis")
    return status


def is_stub_hydrate_payload(payload: object | None) -> bool:
    if not isinstance(payload, dict):
        return False
    return payload.get("source") == _STUB_SOURCE


def hydrate_payload_current(payload: object | None) -> bool:
    """True when a non-stub hydrate payload includes the current lifetime keys."""
    if is_stub_hydrate_payload(payload) or not isinstance(payload, dict):
        return False
    return _CURRENT_PAYLOAD_KEYS.issubset(payload)


def hydrate_payload_truncated(payload: object | None) -> bool:
    """True when a hydrate walk stopped early for page budget."""
    if not isinstance(payload, dict):
        return False
    return payload.get("truncated") is True


def hydrate_dim_blocks_reuse(row: ArchiveWalletModel, *, can_upgrade: bool) -> bool:
    """When True, inner walk and sibling reuse must not short-circuit."""
    if not can_upgrade:
        return False
    if row.wallet_hydrate_status == "hit" and row.lifetime_is_first_trade is None:
        return True
    return row.wallet_hydrate_status == "partial" and hydrate_payload_truncated(row.payload)


async def run_hydrate_arm(context: ArmContext) -> str:
    if not context.ledger.can_spend_hydrate_page():
        return "skipped_budget"
    if context.ledger.hydrate_time_exhausted():
        return "skipped_budget"
    existing = await _latest_wallet(context)
    can_upgrade = context.fetch_hydrate is not None or context.fetch_hydrate_json is not None
    if existing is not None and _reusable_hydrate_status(existing, can_upgrade=can_upgrade):
        return existing.wallet_hydrate_status
    walk = await _run_walk(context)
    context.ledger.hydrate_pages_used += max(1, walk.pages_used)
    model = ArchiveWalletModel(
        proxy_wallet=context.trade.proxy_wallet,
        known_at=datetime.now(UTC),
        wallet_hydrate_status=walk.status,
        lifetime_is_first_trade=walk.lifetime_is_first_trade,
        payload=walk.payload,
        event_horizon_at=walk.event_horizon_at,
    )
    context.session.add(model)
    await context.session.flush()
    return walk.status


async def _run_walk(context: ArmContext) -> HydrateWalkResult:
    runner = context.fetch_hydrate
    if runner is not None:
        return await runner(context)
    fetcher = context.fetch_hydrate_json
    if fetcher is None:
        return _stub_pending()
    remaining = context.archive.enrichment_hydrate_pages - context.ledger.hydrate_pages_used
    return await walk_lifetime_hydrate(
        proxy_wallet=str(context.trade.proxy_wallet),
        trade_ts=context.trade.trade_ts,
        page_budget=max(0, remaining),
        fetch_json=fetcher,
    )


def _stub_pending() -> HydrateWalkResult:
    return HydrateWalkResult(
        status="pending",
        lifetime_is_first_trade=None,
        payload={"source": _STUB_SOURCE},
        event_horizon_at=None,
        pages_used=1,
    )


def _reusable_hydrate_status(existing: ArchiveWalletModel, *, can_upgrade: bool) -> bool:
    """Reuse completed non-stub rows; upgrade stub pending or hit rows missing first-trade flag."""
    if is_stub_hydrate_payload(existing.payload):
        return not can_upgrade and existing.wallet_hydrate_status == "pending"
    if not hydrate_payload_current(existing.payload):
        return False
    if hydrate_dim_blocks_reuse(existing, can_upgrade=can_upgrade):
        return False
    return existing.wallet_hydrate_status in _HIT_STATUSES or existing.wallet_hydrate_status == "ok"


async def _latest_wallet(context: ArmContext) -> ArchiveWalletModel | None:
    result = await context.session.execute(
        select(ArchiveWalletModel)
        .where(ArchiveWalletModel.proxy_wallet == context.trade.proxy_wallet)
        .order_by(ArchiveWalletModel.known_at.desc())
        .limit(1)
    )
    return result.scalar_one_or_none()
