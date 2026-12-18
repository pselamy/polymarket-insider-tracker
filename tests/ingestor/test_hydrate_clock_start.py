"""Hydrate seconds start at hydrate-arm entry, not attempt start."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from polymarket_insider_tracker.config import ArchiveSettings
from polymarket_insider_tracker.ingestor.archive.enrichment import ArmContext, BudgetLedger
from polymarket_insider_tracker.ingestor.archive.wallet_hydrate import run_hydrate_arm
from tests.ingestor.featured_enrichment_harness import memory_factory, stamp, trade_row


def test_hydrate_time_ignores_attempt_started_at_until_marked() -> None:
    ledger = BudgetLedger(wall_seconds=180, rpc_cap=64, hydrate_pages=50, hydrate_seconds=15)
    ledger.started_at = datetime.now(UTC) - timedelta(seconds=120)
    assert ledger.hydrate_time_exhausted() is False
    ledger.mark_hydrate_clock_start(now=datetime.now(UTC) - timedelta(seconds=20))
    assert ledger.hydrate_time_exhausted() is True


def test_mark_hydrate_clock_start_is_idempotent() -> None:
    ledger = BudgetLedger(wall_seconds=180, rpc_cap=64, hydrate_pages=50, hydrate_seconds=15)
    first = datetime(2026, 12, 14, 12, 0, tzinfo=UTC)
    ledger.mark_hydrate_clock_start(now=first)
    ledger.mark_hydrate_clock_start(now=first + timedelta(seconds=30))
    assert ledger.hydrate_started_at == first


@pytest.mark.asyncio
async def test_hydrate_arm_runs_after_long_funding_like_delay() -> None:
    """Alchemy smoke: funding/creation > hydrate_seconds must not pre-skip hydrate."""
    engine, factory, _ = await memory_factory()
    ts = stamp()

    async def _empty_fetch(_path: str, _params: object) -> object:
        return {"trades": 0}

    async with factory() as session:
        trade = trade_row(observation_id="obs-hydrate-clock", trade_ts=ts)
        session.add(trade)
        await session.flush()
        archive = ArchiveSettings(
            ARCHIVE_ENABLED=True,
            ARCHIVE_FEATURING_ENABLED=True,
            ARCHIVE_ENRICHMENT_HYDRATE_PAGES=10,
            ARCHIVE_ENRICHMENT_HYDRATE_SECONDS=15,
        )
        ledger = BudgetLedger.from_settings(archive)
        # Simulate funding/creation already burning attempt wall-clock.
        ledger.started_at = datetime.now(UTC) - timedelta(seconds=90)
        context = ArmContext(
            session=session,
            trade=trade,
            archive=archive,
            ledger=ledger,
            fetch_hydrate_json=_empty_fetch,
        )
        status = await run_hydrate_arm(context)
        assert status != "skipped_budget"
        assert ledger.hydrate_started_at is not None
    await engine.dispose()
