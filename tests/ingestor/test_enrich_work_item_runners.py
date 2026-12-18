"""enrich_work_item + default_arm_runners end-to-end on stub arms."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, datetime, timedelta

import pytest
from eth_abi.abi import encode as abi_encode
from sqlalchemy import select

from polymarket_insider_tracker.config import ArchiveSettings
from polymarket_insider_tracker.ingestor.archive.enrichment import (
    HYDRATE_UPGRADE_TRIGGER,
    ArmContext,
    BudgetLedger,
    enrich_work_item,
)
from polymarket_insider_tracker.ingestor.archive.enrichment_arms import (
    default_arm_runners,
    materialize_fully_enriched_after_arms,
)
from polymarket_insider_tracker.ingestor.archive.funding_sync import FundingLookupResult
from polymarket_insider_tracker.ingestor.archive.receipt_decode import ORDER_FILLED_V2_TOPIC0
from polymarket_insider_tracker.ingestor.archive.wallet_hydrate_fetch import HydrateWalkResult
from polymarket_insider_tracker.storage.models import (
    ArchiveWalletModel,
    EnrichmentWorkItemModel,
    TradeFeaturesModel,
    TradeModel,
)
from polymarket_insider_tracker.storage.repos import FeaturingEnrichmentRepository
from tests.ingestor.featured_enrichment_harness import market_row, memory_factory, stamp, trade_row

_TOKEN = 4242
_WALLET = "0xabc0000000000000000000000000000000000001"


def _pad_addr(addr: str) -> str:
    return "0x" + addr.lower().replace("0x", "").rjust(64, "0")


def _ok_receipt() -> dict[str, object]:
    exchange = "0xe111180000d2663c0091e4f400237545b87b996b"
    data = abi_encode(
        ["uint8", "uint256", "uint256", "uint256", "uint256", "bytes32", "bytes32"],
        [0, _TOKEN, 100, 50, 0, b"\x00" * 32, b"\x00" * 32],
    )
    return {
        "blockNumber": 99,
        "logs": [
            {
                "topics": [
                    ORDER_FILLED_V2_TOPIC0,
                    "0x" + "11" * 32,
                    _pad_addr(_WALLET),
                    _pad_addr(exchange),
                ],
                "data": "0x" + data.hex(),
                "logIndex": 1,
                "blockNumber": 99,
            }
        ],
    }


@pytest.mark.asyncio
async def test_enrich_work_item_persists_stub_arm_statuses() -> None:
    engine, factory, _ = await memory_factory()
    ts = stamp()
    async with factory() as session:
        session.add(market_row(condition_id="cond-1", known_at=ts - timedelta(hours=1)))
        session.add(trade_row(observation_id="obs-1", trade_ts=ts))
        await session.flush()
        work = EnrichmentWorkItemModel(
            observation_id="obs-1",
            trade_ts=ts,
            enrichment_budget_version="b.v1",
            status="claimed",
            trigger="insert_time",
            enqueued_at=ts,
        )
        session.add(work)
        await session.flush()
        archive = ArchiveSettings(ARCHIVE_ENABLED=True, ARCHIVE_FEATURING_ENABLED=True)
        result = await enrich_work_item(
            session, work, archive=archive, runners=default_arm_runners()
        )
        await session.commit()
        assert result.statuses["markets"] == "partial"
        assert result.statuses["receipt"] == "pending"
        assert result.statuses["funding"] == "pending"
        assert result.statuses["hydrate"] == "pending"
        assert result.core_honesty is not None
        assert result.core_honesty.receipt_core.values == {}
        assert result.core_honesty.wallet_funding.ready is False
        trade = await session.get(TradeModel, {"trade_ts": ts, "observation_id": "obs-1"})
        assert trade is not None
        assert trade.receipt_status == "pending"
        assert trade.gamma_enrichment_status == "partial"
        assert trade.funding_lookup_status == "pending"
        assert trade.wallet_hydrate_status == "pending"
        assert trade.fill_fingerprint is not None
    await engine.dispose()


@pytest.mark.asyncio
async def test_markets_failed_when_no_market_row() -> None:
    engine, factory, _ = await memory_factory()
    ts = stamp()
    async with factory() as session:
        session.add(trade_row(observation_id="obs-miss", trade_ts=ts))
        work = EnrichmentWorkItemModel(
            observation_id="obs-miss",
            trade_ts=ts,
            enrichment_budget_version="b.v1",
            status="claimed",
            trigger="insert_time",
            enqueued_at=ts,
        )
        session.add(work)
        await session.flush()
        archive = ArchiveSettings(ARCHIVE_ENABLED=True, ARCHIVE_FEATURING_ENABLED=True)
        result = await enrich_work_item(
            session, work, archive=archive, runners=default_arm_runners()
        )
        assert result.statuses["markets"] == "failed"
    await engine.dispose()


@pytest.mark.asyncio
async def test_arm_statuses_round_trip_via_repo() -> None:
    engine, factory, _ = await memory_factory()
    ts = stamp()
    async with factory() as session:
        session.add(market_row(condition_id="cond-1", known_at=ts - timedelta(minutes=1)))
        session.add(trade_row(observation_id="obs-rt", trade_ts=ts))
        work = EnrichmentWorkItemModel(
            observation_id="obs-rt",
            trade_ts=ts,
            enrichment_budget_version="b.v1",
            status="claimed",
            trigger="insert_time",
            enqueued_at=ts,
        )
        session.add(work)
        await session.flush()
        archive = ArchiveSettings(ARCHIVE_ENABLED=True, ARCHIVE_FEATURING_ENABLED=True)
        await enrich_work_item(session, work, archive=archive, runners=default_arm_runners())
        await FeaturingEnrichmentRepository(session).update_arm_statuses(
            observation_id="obs-rt",
            trade_ts=ts,
            gamma_status="partial",
            receipt_status="pending",
            funding_status="pending",
            hydrate_status="pending",
        )
        await session.commit()
        trade = await session.get(TradeModel, {"trade_ts": ts, "observation_id": "obs-rt"})
        assert trade is not None
        assert trade.receipt_status == "pending"
    await engine.dispose()


@pytest.mark.asyncio
async def test_enrich_work_item_writes_fully_enriched_after_arms() -> None:
    """live_as_of freezes at receipt; fully_enriched lands after funding/hydrate."""
    engine, factory, _ = await memory_factory()
    ts = stamp()

    async def fetch_receipt(_tx: str) -> Mapping[str, object]:
        return _ok_receipt()

    async def fetch_funding(_context: object) -> FundingLookupResult:
        return FundingLookupResult(
            status="miss",
            funding_source="transfer_logs",
            first_funding_exact=None,
            payload={"writer": "transfer_logs", "writer_schema": "transfer_logs_v2"},
        )

    async def fetch_hydrate(_context: object) -> HydrateWalkResult:
        return HydrateWalkResult(
            status="miss",
            lifetime_is_first_trade=None,
            payload={"source": "data_api_v2", "trade_count": 0},
            event_horizon_at=None,
            pages_used=1,
        )

    async with factory() as session:
        session.add(market_row(condition_id="cond-1", known_at=ts - timedelta(hours=1)))
        session.add(
            trade_row(
                observation_id="obs-fe",
                trade_ts=ts,
                wallet=_WALLET,
                token_id=str(_TOKEN),
                price="0.4",
            )
        )
        work = EnrichmentWorkItemModel(
            observation_id="obs-fe",
            trade_ts=ts,
            enrichment_budget_version="b.v1",
            status="claimed",
            trigger="insert_time",
            enqueued_at=ts,
        )
        session.add(work)
        await session.flush()
        archive = ArchiveSettings(ARCHIVE_ENABLED=True, ARCHIVE_FEATURING_ENABLED=True)
        result = await enrich_work_item(
            session,
            work,
            archive=archive,
            runners=default_arm_runners(),
            fetch_receipt=fetch_receipt,
            fetch_funding=fetch_funding,
            fetch_hydrate=fetch_hydrate,
        )
        assert result.statuses["receipt"] == "ok"
        assert result.statuses["funding"] == "miss"
        assert result.statuses["hydrate"] == "miss"
        rows = (
            (
                await session.execute(
                    select(TradeFeaturesModel).where(TradeFeaturesModel.observation_id == "obs-fe")
                )
            )
            .scalars()
            .all()
        )
        by_contract = {row.order_as_of_contract: row for row in rows}
        assert set(by_contract) == {"live_as_of", "fully_enriched"}
        live_core = by_contract["live_as_of"].payload["core"]["fields"]
        fully_core = by_contract["fully_enriched"].payload["core"]["fields"]
        assert live_core["funding_lookup_status"] in {None, "not_attempted"}
        assert fully_core["funding_lookup_status"] == "miss"
        assert fully_core["wallet_hydrate_status"] == "miss"
    await engine.dispose()


def _hit_payload() -> dict[str, object]:
    return {
        "source": "data_api_v2",
        "trade_count": 3,
        "market_count": 1,
        "first_trade_ts": 1_700_000_000,
        "last_trade_ts": 1_700_000_100,
        "lifetime_volume_usdc": 500.0,
        "resolved_bets": 1,
        "wins": 1,
        "expected_wins": 0.5,
        "realized_pnl_sum": 10.0,
        "cost_basis_sum": 100.0,
        "closed_sort": "timestamp_asc",
        "truncated": False,
    }


def _partial_payload() -> dict[str, object]:
    payload = _hit_payload()
    payload["truncated"] = True
    payload["trade_count"] = 50
    return payload


@pytest.mark.asyncio
async def test_hydrate_upgrade_rewrites_fully_enriched_useful() -> None:
    """FE written under partial must rematerialize Useful when upgrade hits."""
    engine, factory, _ = await memory_factory()
    ts = stamp()

    async def fetch_receipt(_tx: str) -> Mapping[str, object]:
        return _ok_receipt()

    async def fetch_funding(_context: object) -> FundingLookupResult:
        return FundingLookupResult(
            status="miss",
            funding_source="transfer_logs",
            first_funding_exact=None,
            payload={"writer": "transfer_logs", "writer_schema": "transfer_logs_v2"},
        )

    async def fetch_hydrate(_context: object) -> HydrateWalkResult:
        return HydrateWalkResult(
            status="partial",
            lifetime_is_first_trade=None,
            payload=_partial_payload(),
            event_horizon_at=None,
            pages_used=1,
        )

    async with factory() as session:
        session.add(market_row(condition_id="cond-1", known_at=ts - timedelta(hours=1)))
        trade = trade_row(
            observation_id="obs-upgrade-fe",
            trade_ts=ts,
            wallet=_WALLET,
            token_id=str(_TOKEN),
            price="0.4",
        )
        session.add(trade)
        archive = ArchiveSettings(
            ARCHIVE_ENABLED=True,
            ARCHIVE_FEATURING_ENABLED=True,
            ARCHIVE_ENRICHMENT_HYDRATE_PAGES=50,
            ARCHIVE_ENRICHMENT_HYDRATE_PAGES_HEAVY=200,
        )
        insert_work = EnrichmentWorkItemModel(
            observation_id="obs-upgrade-fe",
            trade_ts=ts,
            enrichment_budget_version=archive.enrichment_budget_version,
            status="claimed",
            trigger="insert_time",
            enqueued_at=ts,
        )
        session.add(insert_work)
        await session.flush()
        await enrich_work_item(
            session,
            insert_work,
            archive=archive,
            runners=default_arm_runners(),
            fetch_receipt=fetch_receipt,
            fetch_funding=fetch_funding,
            fetch_hydrate=fetch_hydrate,
        )
        first_fe = (
            await session.execute(
                select(TradeFeaturesModel).where(
                    TradeFeaturesModel.observation_id == "obs-upgrade-fe",
                    TradeFeaturesModel.order_as_of_contract == "fully_enriched",
                )
            )
        ).scalar_one()
        assert first_fe.payload["useful"]["field_status"]["lifetime_is_first_trade"] == (
            "gated_hydrate"
        )

        # Prefer a later hit dim over the truncated partial from insert_time
        # (partial known_at uses wall-clock now during the arm walk).
        session.add(
            ArchiveWalletModel(
                proxy_wallet=_WALLET,
                known_at=datetime.now(UTC) + timedelta(seconds=5),
                wallet_hydrate_status="hit",
                lifetime_is_first_trade=False,
                payload=_hit_payload(),
                event_horizon_at=ts,
            )
        )
        await session.flush()
        # enrich_work_item loads by work.trade_ts; SQLite may store a naive twin.
        trade = (
            await session.execute(
                select(TradeModel).where(TradeModel.observation_id == "obs-upgrade-fe")
            )
        ).scalar_one()
        assert trade.fill_fingerprint
        trade.wallet_hydrate_status = "hit"
        trade.receipt_status = "ok"
        if trade.trade_ts.tzinfo is None:
            trade.trade_ts = trade.trade_ts.replace(tzinfo=UTC)
        await session.flush()
        context = ArmContext(
            session=session,
            trade=trade,
            archive=archive,
            ledger=BudgetLedger.from_settings(archive),
            work_trigger=HYDRATE_UPGRADE_TRIGGER,
        )
        await materialize_fully_enriched_after_arms(context)
        assert trade.wallet_hydrate_status == "hit"
        rows = (
            (
                await session.execute(
                    select(TradeFeaturesModel).where(
                        TradeFeaturesModel.observation_id == "obs-upgrade-fe"
                    )
                )
            )
            .scalars()
            .all()
        )
        by_contract = {row.order_as_of_contract: row for row in rows}
        assert len(rows) == 2
        assert (
            by_contract["fully_enriched"].payload["useful"]["field_status"][
                "lifetime_is_first_trade"
            ]
            == "ok"
        )
        assert (
            by_contract["live_as_of"].payload["useful"]["field_status"]["lifetime_is_first_trade"]
            == "gated_hydrate"
        )
    await engine.dispose()
