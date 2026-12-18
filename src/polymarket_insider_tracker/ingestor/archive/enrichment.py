"""Budgeted enrichment arm orchestration."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from polymarket_insider_tracker.config import ArchiveSettings
from polymarket_insider_tracker.storage.models import EnrichmentWorkItemModel, TradeModel
from polymarket_insider_tracker.storage.repos import FeaturingEnrichmentRepository

if TYPE_CHECKING:
    from polymarket_insider_tracker.ingestor.archive.core_producers import CoreHonestyReport
    from polymarket_insider_tracker.ingestor.archive.funding_sync import FundingLookupRunner
    from polymarket_insider_tracker.ingestor.archive.wallet_hydrate import HydrateWalkRunner
    from polymarket_insider_tracker.ingestor.archive.wallet_hydrate_fetch import (
        HydrateJsonFetcher,
    )

ReceiptFetcher = Callable[[str], Awaitable[Mapping[str, object] | None]]

__all__ = [
    "ARM_ORDER",
    "ArmContext",
    "ArmRunner",
    "BudgetLedger",
    "EnrichmentAttemptResult",
    "FULLY_ENRICHED_REPLACE_TRIGGERS",
    "HYDRATE_UPGRADE_TRIGGER",
    "INSERT_TIME_BACKLOG_PRESSURE",
    "enrich_work_item",
    "run_enrichment_attempt",
]

# Orchestration key "markets" persists to trades.gamma_enrichment_status.
ARM_ORDER = ("markets", "receipt", "funding", "hydrate")
DEGRADE_ARMS = frozenset({"hydrate", "funding", "receipt"})
RPC_ARMS = frozenset({"receipt", "funding"})
# Live insert_time depth that warrants deferring non-critical rescans / upgrades.
INSERT_TIME_BACKLOG_PRESSURE = 3
# Lower-priority claim trigger for truncated-hydrate completion (after insert_time/retry).
HYDRATE_UPGRADE_TRIGGER = "hydrate_upgrade"
# Triggers that may rewrite fully_enriched (Core+Useful same pass); live_as_of stays frozen.
FULLY_ENRICHED_REPLACE_TRIGGERS = frozenset({HYDRATE_UPGRADE_TRIGGER, "retry"})

ArmRunner = Callable[["ArmContext"], Awaitable[str]]


@dataclass
class BudgetLedger:
    """Tracks provisional wall / RPC / hydrate spend for one attempt."""

    wall_seconds: int
    rpc_cap: int
    hydrate_pages: int
    hydrate_seconds: int
    rpc_used: int = 0
    hydrate_pages_used: int = 0
    started_at: datetime = field(default_factory=lambda: datetime.now(UTC))
    # Hydrate page-time budget starts when the hydrate arm begins — not when
    # funding/creation burned attempt wall-clock (Alchemy smoke 2026-12-14).
    hydrate_started_at: datetime | None = None

    @classmethod
    def from_settings(cls, archive: ArchiveSettings) -> BudgetLedger:
        return cls(
            wall_seconds=archive.enrichment_wall_seconds,
            rpc_cap=archive.enrichment_rpc_cap,
            hydrate_pages=archive.enrichment_hydrate_pages,
            hydrate_seconds=archive.enrichment_hydrate_seconds,
        )

    def wall_exhausted(self, *, now: datetime | None = None) -> bool:
        current = now if now is not None else datetime.now(UTC)
        elapsed = (current - self.started_at).total_seconds()
        return elapsed >= self.wall_seconds

    def can_spend_rpc(self, count: int = 1) -> bool:
        return self.rpc_used + count <= self.rpc_cap

    def spend_rpc(self, count: int = 1) -> None:
        self.rpc_used += count

    def can_spend_hydrate_page(self) -> bool:
        return self.hydrate_pages_used < self.hydrate_pages

    def mark_hydrate_clock_start(self, *, now: datetime | None = None) -> None:
        """Start hydrate seconds only once, at hydrate-arm entry."""
        if self.hydrate_started_at is not None:
            return
        self.hydrate_started_at = now if now is not None else datetime.now(UTC)

    def hydrate_time_exhausted(self, *, now: datetime | None = None) -> bool:
        if self.hydrate_started_at is None:
            return False
        current = now if now is not None else datetime.now(UTC)
        elapsed = (current - self.hydrate_started_at).total_seconds()
        return elapsed >= self.hydrate_seconds


@dataclass
class ArmContext:
    """Shared context for one featured enrichment attempt."""

    session: AsyncSession
    trade: TradeModel
    archive: ArchiveSettings
    ledger: BudgetLedger
    fetch_receipt: ReceiptFetcher | None = None
    fetch_hydrate_json: HydrateJsonFetcher | None = None
    fetch_hydrate: HydrateWalkRunner | None = None
    fetch_funding: FundingLookupRunner | None = None
    work_trigger: str = "insert_time"


@dataclass(frozen=True)
class EnrichmentAttemptResult:
    """Per-arm statuses for one featured enrichment attempt."""

    statuses: dict[str, str]
    enrichment_budget_version: str
    trade_missing: bool = False
    core_honesty: CoreHonestyReport | None = None


def run_enrichment_attempt(
    *,
    archive: ArchiveSettings,
    reuse: dict[str, str] | None = None,
    force_skip: frozenset[str] | None = None,
    budget: BudgetLedger | None = None,
) -> EnrichmentAttemptResult:
    """Synchronous status planning helper (tests / degrade rules)."""
    ledger = budget if budget is not None else BudgetLedger.from_settings(archive)
    prior: dict[str, str] = {} if reuse is None else reuse
    skip: frozenset[str] = frozenset() if force_skip is None else force_skip
    statuses = {arm: _simulate_arm(arm, prior=prior, skip=skip, ledger=ledger) for arm in ARM_ORDER}
    return EnrichmentAttemptResult(
        statuses=statuses,
        enrichment_budget_version=archive.enrichment_budget_version,
    )


async def enrich_work_item(
    session: AsyncSession,
    work: EnrichmentWorkItemModel,
    *,
    archive: ArchiveSettings,
    runners: dict[str, ArmRunner],
    fetch_receipt: ReceiptFetcher | None = None,
    fetch_hydrate_json: HydrateJsonFetcher | None = None,
    fetch_hydrate: HydrateWalkRunner | None = None,
    fetch_funding: FundingLookupRunner | None = None,
) -> EnrichmentAttemptResult:
    """Claimed work: run arms in order and persist per-arm statuses."""
    from polymarket_insider_tracker.ingestor.archive.shared_arms import (
        apply_tape_pair_assist,
        load_shared_arm_reuse,
    )

    trade = await _load_trade(session, work.observation_id, work.trade_ts)
    if trade is None:
        return EnrichmentAttemptResult(
            {},
            archive.enrichment_budget_version,
            trade_missing=True,
        )
    ledger = BudgetLedger.from_settings(archive)
    context = ArmContext(
        session=session,
        trade=trade,
        archive=archive,
        ledger=ledger,
        fetch_receipt=fetch_receipt,
        fetch_hydrate_json=fetch_hydrate_json,
        fetch_hydrate=fetch_hydrate,
        fetch_funding=fetch_funding,
        work_trigger=work.trigger,
    )
    reuse = await load_shared_arm_reuse(session, trade)
    statuses = await _execute_arms(context, runners, reuse=reuse)
    await apply_tape_pair_assist(session, trade)
    await _persist_statuses(session, work, statuses)
    await _materialize_fully_enriched_after_arms(context, statuses)
    honesty = _core_honesty_snapshot(trade, statuses)
    return EnrichmentAttemptResult(
        statuses,
        archive.enrichment_budget_version,
        core_honesty=honesty,
    )


async def _materialize_fully_enriched_after_arms(
    context: ArmContext, statuses: dict[str, str]
) -> None:
    """Write fully_enriched only after the full arm pass (funding/hydrate included)."""
    from polymarket_insider_tracker.ingestor.archive.enrichment_arms import (
        materialize_fully_enriched_after_arms,
    )

    _stamp_trade_arm_statuses(context.trade, statuses)
    await materialize_fully_enriched_after_arms(context)


def _stamp_trade_arm_statuses(trade: TradeModel, statuses: Mapping[str, str]) -> None:
    if "markets" in statuses:
        trade.gamma_enrichment_status = statuses["markets"]
    if "receipt" in statuses:
        trade.receipt_status = statuses["receipt"]
    if "funding" in statuses:
        trade.funding_lookup_status = statuses["funding"]
    if "hydrate" in statuses:
        trade.wallet_hydrate_status = statuses["hydrate"]


async def _execute_arms(
    context: ArmContext,
    runners: dict[str, ArmRunner],
    *,
    reuse: dict[str, str],
) -> dict[str, str]:
    statuses: dict[str, str] = {}
    for arm in ARM_ORDER:
        statuses[arm] = await _execute_one(arm, context, runners, reuse=reuse)
    return statuses


async def _execute_one(
    arm: str,
    context: ArmContext,
    runners: dict[str, ArmRunner],
    *,
    reuse: dict[str, str],
) -> str:
    if arm in reuse:
        return await _status_from_reuse(arm, context, reuse[arm])
    if arm == "markets":
        return await runners["markets"](context)
    if _budget_blocks(arm, context.ledger):
        return "skipped_budget"
    return await runners[arm](context)


async def _status_from_reuse(arm: str, context: ArmContext, status: str) -> str:
    if arm != "receipt":
        return status
    from polymarket_insider_tracker.ingestor.archive.enrichment_arms import (
        apply_observation_fingerprint,
    )

    context.trade.receipt_status = status
    await apply_observation_fingerprint(context, receipt_status=status)
    return status


async def _persist_statuses(
    session: AsyncSession, work: EnrichmentWorkItemModel, statuses: dict[str, str]
) -> None:
    await FeaturingEnrichmentRepository(session).update_arm_statuses(
        observation_id=work.observation_id,
        trade_ts=work.trade_ts,
        gamma_status=statuses.get("markets"),
        receipt_status=statuses.get("receipt"),
        funding_status=statuses.get("funding"),
        hydrate_status=statuses.get("hydrate"),
    )


def _core_honesty_snapshot(trade: TradeModel, statuses: dict[str, str]) -> Any:
    """Non-blocking Core honesty map; never raises into the insert path."""
    from polymarket_insider_tracker.ingestor.archive.core_producers import (
        evaluate_core_arm_honesty,
    )

    return evaluate_core_arm_honesty(
        statuses,
        log_index=trade.log_index,
        block_number=trade.block_number,
        onchain_direction=trade.onchain_direction,
    )


def _simulate_arm(
    arm: str,
    *,
    prior: dict[str, str],
    skip: frozenset[str],
    ledger: BudgetLedger,
) -> str:
    if arm in prior:
        return prior[arm]
    if arm == "markets":
        # Snapshot join honesty matches run_markets_arm (not a full Gamma ok).
        return "failed" if arm in skip else "partial"
    return _simulate_degradable(arm, skip=skip, ledger=ledger)


def _simulate_degradable(arm: str, *, skip: frozenset[str], ledger: BudgetLedger) -> str:
    if arm in skip:
        return "skipped_budget"
    if arm == "hydrate":
        ledger.mark_hydrate_clock_start()
    if _budget_blocks(arm, ledger):
        return "skipped_budget"
    _charge_simulated(arm, ledger)
    # Match stub arm honesty (real ok/partial only after producers exist).
    return "pending"


def _budget_blocks(arm: str, ledger: BudgetLedger) -> bool:
    if arm not in DEGRADE_ARMS:
        return False
    if ledger.wall_exhausted():
        return True
    return _resource_blocks(arm, ledger)


def _resource_blocks(arm: str, ledger: BudgetLedger) -> bool:
    if arm in RPC_ARMS:
        return not ledger.can_spend_rpc()
    if arm == "hydrate":
        return not ledger.can_spend_hydrate_page() or ledger.hydrate_time_exhausted()
    return False


def _charge_simulated(arm: str, ledger: BudgetLedger) -> None:
    if arm in RPC_ARMS:
        ledger.spend_rpc(1)
    if arm == "hydrate":
        ledger.hydrate_pages_used += 1


async def _load_trade(
    session: AsyncSession, observation_id: str, trade_ts: datetime
) -> TradeModel | None:
    result = await session.execute(
        select(TradeModel)
        .where(TradeModel.observation_id == observation_id)
        .where(TradeModel.trade_ts == trade_ts)
        .limit(1)
    )
    return result.scalar_one_or_none()
