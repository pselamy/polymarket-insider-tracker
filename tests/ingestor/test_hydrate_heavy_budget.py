"""Regression: selective heavy hydrate budget (T047 / S-029 truncated re-walk)."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest
from sqlalchemy import select

from polymarket_insider_tracker.config import ArchiveSettings
from polymarket_insider_tracker.ingestor.archive.enrichment import (
    HYDRATE_UPGRADE_TRIGGER,
    ArmContext,
    BudgetLedger,
)
from polymarket_insider_tracker.ingestor.archive.wallet_hydrate import run_hydrate_arm
from polymarket_insider_tracker.ingestor.archive.wallet_hydrate_fetch import (
    HydrateWalkResult,
    walk_lifetime_hydrate,
)
from polymarket_insider_tracker.storage.models import ArchiveWalletModel, EnrichmentWorkItemModel
from tests.ingestor.featured_enrichment_harness import memory_factory, stamp, trade_row


def _trunc_payload(*, trade_count: int = 49000) -> dict[str, object]:
    return {
        "source": "data_api_v2",
        "trade_count": trade_count,
        "market_count": 10,
        "first_trade_ts": 1,
        "resolved_bets": 0,
        "wins": 0,
        "expected_wins": None,
        "last_trade_ts": None,
        "lifetime_volume_usdc": 0.0,
        "realized_pnl_sum": 0.0,
        "cost_basis_sum": 0.0,
        "closed_sort": "timestamp_asc",
        "truncated": True,
    }


@pytest.mark.asyncio
async def test_arm_passes_heavy_page_budget_when_prior_truncated(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """S-029 re-walk: truncated prior must start on HEAVY pages, not standard 50."""
    engine, factory, _ = await memory_factory()
    ts = stamp()
    captured: dict[str, object] = {}

    async def fake_walk(**kwargs: object) -> HydrateWalkResult:
        captured.update(kwargs)
        return HydrateWalkResult(
            status="hit",
            lifetime_is_first_trade=False,
            payload={"source": "data_api_v2", "truncated": False, "trade_count": 100},
            event_horizon_at=ts,
            pages_used=60,
        )

    monkeypatch.setattr(
        "polymarket_insider_tracker.ingestor.archive.wallet_hydrate.walk_lifetime_hydrate",
        fake_walk,
    )
    async with factory() as session:
        trade = trade_row(observation_id="obs-heavy-1", trade_ts=ts, wallet="0xheavy1")
        session.add(trade)
        session.add(
            ArchiveWalletModel(
                proxy_wallet="0xheavy1",
                known_at=datetime(2026, 12, 1, tzinfo=UTC),
                wallet_hydrate_status="partial",
                lifetime_is_first_trade=None,
                payload=_trunc_payload(),
            )
        )
        await session.flush()
        archive = ArchiveSettings(
            ARCHIVE_ENABLED=True,
            ARCHIVE_FEATURING_ENABLED=True,
            ARCHIVE_ENRICHMENT_HYDRATE_PAGES=50,
            ARCHIVE_ENRICHMENT_HYDRATE_PAGES_HEAVY=200,
            ARCHIVE_ENRICHMENT_HYDRATE_SECONDS=45,
            ARCHIVE_ENRICHMENT_HYDRATE_SECONDS_HEAVY=120,
        )
        context = ArmContext(
            session=session,
            trade=trade,
            archive=archive,
            ledger=BudgetLedger.from_settings(archive),
            fetch_hydrate_json=lambda *_a, **_k: None,  # type: ignore[arg-type]
            work_trigger=HYDRATE_UPGRADE_TRIGGER,
        )
        status = await run_hydrate_arm(context)
        assert status == "hit"
        assert captured["page_budget"] == 200
        assert "page_budget_heavy" not in captured or captured.get("page_budget_heavy") is None
        assert context.ledger.hydrate_pages == 200
        assert context.ledger.hydrate_seconds == 120
        assert context.ledger.hydrate_pages_used == 60
    await engine.dispose()


@pytest.mark.asyncio
async def test_insert_time_stays_standard_and_enqueues_hydrate_upgrade(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Insert-time truncated walks stay on standard pages and queue a heavy upgrade."""
    engine, factory, _ = await memory_factory()
    ts = stamp()
    captured: dict[str, object] = {}

    async def fake_walk(**kwargs: object) -> HydrateWalkResult:
        captured.update(kwargs)
        return HydrateWalkResult(
            status="partial",
            lifetime_is_first_trade=None,
            payload=_trunc_payload(trade_count=100),
            event_horizon_at=None,
            pages_used=50,
        )

    monkeypatch.setattr(
        "polymarket_insider_tracker.ingestor.archive.wallet_hydrate.walk_lifetime_hydrate",
        fake_walk,
    )
    async with factory() as session:
        trade = trade_row(observation_id="obs-defer-1", trade_ts=ts, wallet="0xdefer1")
        session.add(trade)
        session.add(
            ArchiveWalletModel(
                proxy_wallet="0xdefer1",
                known_at=datetime(2026, 12, 1, tzinfo=UTC),
                wallet_hydrate_status="partial",
                lifetime_is_first_trade=None,
                payload=_trunc_payload(),
            )
        )
        await session.flush()
        archive = ArchiveSettings(
            ARCHIVE_ENABLED=True,
            ARCHIVE_FEATURING_ENABLED=True,
            ARCHIVE_ENRICHMENT_HYDRATE_PAGES=50,
            ARCHIVE_ENRICHMENT_HYDRATE_PAGES_HEAVY=200,
            ARCHIVE_ENRICHMENT_HYDRATE_SECONDS=45,
            ARCHIVE_ENRICHMENT_HYDRATE_SECONDS_HEAVY=120,
        )
        context = ArmContext(
            session=session,
            trade=trade,
            archive=archive,
            ledger=BudgetLedger.from_settings(archive),
            fetch_hydrate_json=lambda *_a, **_k: None,  # type: ignore[arg-type]
            work_trigger="insert_time",
        )
        await run_hydrate_arm(context)
        assert captured["page_budget"] == 50
        assert captured.get("page_budget_heavy") is None
        assert context.ledger.hydrate_pages == 50
        upgrades = (
            (
                await session.execute(
                    select(EnrichmentWorkItemModel).where(
                        EnrichmentWorkItemModel.trigger == HYDRATE_UPGRADE_TRIGGER
                    )
                )
            )
            .scalars()
            .all()
        )
        assert len(upgrades) == 1
        assert upgrades[0].observation_id == "obs-defer-1"
        assert upgrades[0].status == "pending"
    await engine.dispose()


@pytest.mark.asyncio
async def test_arm_keeps_standard_budget_without_truncated_prior(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """First walk: standard remaining pages; heavy only via stats escalation kwarg."""
    engine, factory, _ = await memory_factory()
    ts = stamp()
    captured: dict[str, object] = {}

    async def fake_walk(**kwargs: object) -> HydrateWalkResult:
        captured.update(kwargs)
        return HydrateWalkResult(
            status="hit",
            lifetime_is_first_trade=True,
            payload={"source": "data_api_v2", "truncated": False, "trade_count": 0},
            event_horizon_at=ts,
            pages_used=2,
        )

    monkeypatch.setattr(
        "polymarket_insider_tracker.ingestor.archive.wallet_hydrate.walk_lifetime_hydrate",
        fake_walk,
    )
    async with factory() as session:
        trade = trade_row(observation_id="obs-std-1", trade_ts=ts, wallet="0xstd1")
        session.add(trade)
        await session.flush()
        archive = ArchiveSettings(
            ARCHIVE_ENABLED=True,
            ARCHIVE_FEATURING_ENABLED=True,
            ARCHIVE_ENRICHMENT_HYDRATE_PAGES=50,
            ARCHIVE_ENRICHMENT_HYDRATE_PAGES_HEAVY=200,
            ARCHIVE_ENRICHMENT_HYDRATE_SECONDS=45,
            ARCHIVE_ENRICHMENT_HYDRATE_SECONDS_HEAVY=120,
        )
        context = ArmContext(
            session=session,
            trade=trade,
            archive=archive,
            ledger=BudgetLedger.from_settings(archive),
            fetch_hydrate_json=lambda *_a, **_k: None,  # type: ignore[arg-type]
        )
        status = await run_hydrate_arm(context)
        assert status == "hit"
        assert captured["page_budget"] == 50
        assert captured.get("page_budget_heavy") is None
        assert context.ledger.hydrate_pages == 50
        assert context.ledger.hydrate_seconds == 45
    await engine.dispose()


@pytest.mark.asyncio
async def test_arm_ignores_heavy_when_disabled_even_if_truncated(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Heavy pages 0/≤standard must not escalate truncated re-walks."""
    engine, factory, _ = await memory_factory()
    ts = stamp()
    captured: dict[str, object] = {}

    async def fake_walk(**kwargs: object) -> HydrateWalkResult:
        captured.update(kwargs)
        return HydrateWalkResult(
            status="partial",
            lifetime_is_first_trade=None,
            payload=_trunc_payload(trade_count=100),
            event_horizon_at=None,
            pages_used=50,
        )

    monkeypatch.setattr(
        "polymarket_insider_tracker.ingestor.archive.wallet_hydrate.walk_lifetime_hydrate",
        fake_walk,
    )
    async with factory() as session:
        trade = trade_row(observation_id="obs-off-1", trade_ts=ts, wallet="0xoff1")
        session.add(trade)
        session.add(
            ArchiveWalletModel(
                proxy_wallet="0xoff1",
                known_at=datetime(2026, 12, 1, tzinfo=UTC),
                wallet_hydrate_status="partial",
                lifetime_is_first_trade=None,
                payload=_trunc_payload(),
            )
        )
        await session.flush()
        archive = ArchiveSettings(
            ARCHIVE_ENABLED=True,
            ARCHIVE_FEATURING_ENABLED=True,
            ARCHIVE_ENRICHMENT_HYDRATE_PAGES=50,
            ARCHIVE_ENRICHMENT_HYDRATE_PAGES_HEAVY=0,
            ARCHIVE_ENRICHMENT_HYDRATE_SECONDS_HEAVY=0,
        )
        context = ArmContext(
            session=session,
            trade=trade,
            archive=archive,
            ledger=BudgetLedger.from_settings(archive),
            fetch_hydrate_json=lambda *_a, **_k: None,  # type: ignore[arg-type]
        )
        await run_hydrate_arm(context)
        assert captured["page_budget"] == 50
        assert captured.get("page_budget_heavy") is None
        assert context.ledger.hydrate_pages == 50
    await engine.dispose()


@pytest.mark.asyncio
async def test_walk_stays_partial_when_heavy_still_insufficient() -> None:
    """Regression: heavy escalation must not fake hit if pages still bind."""
    calls = {"trades": 0}

    async def fetch(path: str, _params: dict[str, str]) -> object:
        if path.endswith("/user-stats"):
            return {"data": {"trades": 50_000}}
        if path.endswith("/positions"):
            return {"data": [], "pagination": {"next_cursor": None, "has_more": False}}
        calls["trades"] += 1
        return {
            "data": [{"id": f"t{calls['trades']}", "timestamp": 1764547200, "conditionId": "c1"}],
            "pagination": {"next_cursor": "c", "has_more": True},
        }

    result = await walk_lifetime_hydrate(
        proxy_wallet="0xabc",
        trade_ts=stamp(),
        page_budget=3,
        page_budget_heavy=5,
        fetch_json=fetch,
    )
    assert result.status == "partial"
    assert result.payload["truncated"] is True
    assert calls["trades"] == 4  # heavy budget 5 = 1 stats + 4 trade pages


@pytest.mark.asyncio
async def test_truncated_prior_rewalk_persists_new_dim() -> None:
    """End-to-end arm: truncated prior + heavy settings writes a new wallet row."""
    engine, factory, _ = await memory_factory()
    ts = stamp()

    async def fetch(path: str, _params: dict[str, str]) -> object:
        if path.endswith("/user-stats"):
            return {"data": {"trades": 2}}
        if path.endswith("/positions"):
            return {"data": [], "pagination": {"next_cursor": None, "has_more": False}}
        return {
            "data": [
                {"id": "t1", "timestamp": int(ts.timestamp()) - 10, "conditionId": "c1"},
                {"id": "t2", "timestamp": int(ts.timestamp()) - 5, "conditionId": "c1"},
            ],
            "pagination": {"next_cursor": None, "has_more": False},
        }

    async with factory() as session:
        trade = trade_row(observation_id="obs-rewalk", trade_ts=ts, wallet="0xrewalk")
        session.add(trade)
        session.add(
            ArchiveWalletModel(
                proxy_wallet="0xrewalk",
                known_at=datetime(2026, 11, 1, tzinfo=UTC),
                wallet_hydrate_status="partial",
                lifetime_is_first_trade=None,
                payload=_trunc_payload(),
            )
        )
        await session.flush()
        archive = ArchiveSettings(
            ARCHIVE_ENABLED=True,
            ARCHIVE_FEATURING_ENABLED=True,
            ARCHIVE_ENRICHMENT_HYDRATE_PAGES=50,
            ARCHIVE_ENRICHMENT_HYDRATE_PAGES_HEAVY=200,
            ARCHIVE_ENRICHMENT_HYDRATE_SECONDS_HEAVY=120,
        )
        context = ArmContext(
            session=session,
            trade=trade,
            archive=archive,
            ledger=BudgetLedger.from_settings(archive),
            fetch_hydrate_json=fetch,
            work_trigger=HYDRATE_UPGRADE_TRIGGER,
        )
        status = await run_hydrate_arm(context)
        assert status == "hit"
        rows = (
            (
                await session.execute(
                    select(ArchiveWalletModel)
                    .where(ArchiveWalletModel.proxy_wallet == "0xrewalk")
                    .order_by(ArchiveWalletModel.known_at)
                )
            )
            .scalars()
            .all()
        )
        assert len(rows) == 2
        assert rows[-1].wallet_hydrate_status == "hit"
        assert rows[-1].payload["truncated"] is False
        assert rows[-1].lifetime_is_first_trade is False
    await engine.dispose()
