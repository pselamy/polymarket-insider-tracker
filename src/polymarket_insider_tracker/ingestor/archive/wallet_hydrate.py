"""Lifetime hydrate arm and versioned wallets writes."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from datetime import UTC, datetime

from sqlalchemy import select

from polymarket_insider_tracker.ingestor.archive.enrichment import (
    HYDRATE_UPGRADE_TRIGGER,
    ArmContext,
)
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
    {
        "trade_count",
        "market_count",
        "first_trade_ts",
        "last_trade_ts",
        "lifetime_volume_usdc",
        "resolved_bets",
        "realized_pnl_sum",
        "cost_basis_sum",
        "closed_sort",
    }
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


def _hit_missing_first_trade_clock(row: ArchiveWalletModel) -> bool:
    """Complete empty history still needs this trade's timestamp as the first clock."""
    if row.wallet_hydrate_status != "hit" or row.lifetime_is_first_trade is not True:
        return False
    payload = row.payload if isinstance(row.payload, dict) else {}
    return payload.get("first_trade_ts") is None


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
    if _hit_missing_first_trade_clock(row):
        return True
    return row.wallet_hydrate_status == "partial" and hydrate_payload_truncated(row.payload)


async def run_hydrate_arm(context: ArmContext) -> str:
    existing = await _latest_wallet(context)
    allow_heavy = _allow_heavy_hydrate(context)
    heavy = allow_heavy and _resolve_heavy_hydrate(context, existing)
    _apply_heavy_ledger_caps(context, heavy=heavy)
    # Start hydrate seconds here so funding/creation wall-clock does not consume them.
    context.ledger.mark_hydrate_clock_start()
    skipped = _hydrate_budget_skip(context)
    if skipped is not None:
        return skipped
    can_upgrade = context.fetch_hydrate is not None or context.fetch_hydrate_json is not None
    if existing is not None and _reusable_hydrate_status(existing, can_upgrade=can_upgrade):
        return existing.wallet_hydrate_status
    return await _walk_and_persist(context, heavy=heavy, allow_heavy=allow_heavy)


def _hydrate_budget_skip(context: ArmContext) -> str | None:
    if not context.ledger.can_spend_hydrate_page():
        return "skipped_budget"
    if context.ledger.hydrate_time_exhausted():
        return "skipped_budget"
    return None


async def _walk_and_persist(context: ArmContext, *, heavy: bool, allow_heavy: bool) -> str:
    walk = await _run_walk(context, heavy=heavy, allow_heavy=allow_heavy)
    context.ledger.hydrate_pages_used += max(1, walk.pages_used)
    context.session.add(
        ArchiveWalletModel(
            proxy_wallet=context.trade.proxy_wallet,
            known_at=datetime.now(UTC),
            wallet_hydrate_status=walk.status,
            lifetime_is_first_trade=walk.lifetime_is_first_trade,
            payload=walk.payload,
            event_horizon_at=walk.event_horizon_at,
        )
    )
    await context.session.flush()
    await _enqueue_hydrate_upgrade_if_truncated(context, walk.payload)
    return walk.status


def _allow_heavy_hydrate(context: ArmContext) -> bool:
    """Heavy walks run only on the dedicated upgrade trigger (keeps insert_time short)."""
    return context.work_trigger == HYDRATE_UPGRADE_TRIGGER


def _resolve_heavy_hydrate(context: ArmContext, existing: ArchiveWalletModel | None) -> bool:
    """Selective heavy when configured and the prior walk stopped early."""
    if not _heavy_pages_configured(context):
        return False
    return existing is not None and hydrate_payload_truncated(existing.payload)


def _heavy_pages_configured(context: ArmContext) -> bool:
    return context.archive.enrichment_hydrate_pages_heavy > context.archive.enrichment_hydrate_pages


def _apply_heavy_ledger_caps(context: ArmContext, *, heavy: bool) -> None:
    """Raise ledger hydrate page/time caps for a selective heavy attempt."""
    if not heavy:
        return
    pages = context.archive.enrichment_hydrate_pages_heavy
    seconds = context.archive.enrichment_hydrate_seconds_heavy
    if pages > context.ledger.hydrate_pages:
        context.ledger.hydrate_pages = pages
    if seconds > context.ledger.hydrate_seconds:
        context.ledger.hydrate_seconds = seconds


async def _run_walk(context: ArmContext, *, heavy: bool, allow_heavy: bool) -> HydrateWalkResult:
    runner = context.fetch_hydrate
    if runner is not None:
        return await runner(context)
    fetcher = context.fetch_hydrate_json
    if fetcher is None:
        return _stub_pending()
    used = context.ledger.hydrate_pages_used
    standard_cap = context.archive.enrichment_hydrate_pages
    heavy_cap = context.archive.enrichment_hydrate_pages_heavy
    standard_remaining = max(0, standard_cap - used)
    heavy_remaining = _heavy_remaining(heavy_cap, standard_cap, used, allow_heavy=allow_heavy)
    if heavy:
        return await walk_lifetime_hydrate(
            proxy_wallet=str(context.trade.proxy_wallet),
            trade_ts=context.trade.trade_ts,
            page_budget=max(0, heavy_cap - used),
            fetch_json=fetcher,
        )
    return await walk_lifetime_hydrate(
        proxy_wallet=str(context.trade.proxy_wallet),
        trade_ts=context.trade.trade_ts,
        page_budget=standard_remaining,
        page_budget_heavy=heavy_remaining,
        fetch_json=fetcher,
    )


def _heavy_remaining(
    heavy_cap: int, standard_cap: int, used: int, *, allow_heavy: bool
) -> int | None:
    if not allow_heavy or heavy_cap <= standard_cap:
        return None
    return max(0, heavy_cap - used)


async def _enqueue_hydrate_upgrade_if_truncated(context: ArmContext, payload: object) -> None:
    """Queue a lower-priority heavy walk when this attempt stopped early."""
    if context.work_trigger == HYDRATE_UPGRADE_TRIGGER:
        return
    if not _heavy_pages_configured(context) or not hydrate_payload_truncated(payload):
        return
    from polymarket_insider_tracker.storage.repos import FeaturingEnrichmentRepository

    await FeaturingEnrichmentRepository(context.session).enqueue_work(
        observation_id=context.trade.observation_id,
        trade_ts=context.trade.trade_ts,
        enrichment_budget_version=context.archive.enrichment_budget_version,
        trigger=HYDRATE_UPGRADE_TRIGGER,
        enqueued_at=datetime.now(UTC),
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
