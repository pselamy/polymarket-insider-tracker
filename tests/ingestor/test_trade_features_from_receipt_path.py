"""Receipt path: fingerprint always; live_as_of only after receipt ok/partial."""

from __future__ import annotations

from typing import Any, cast

import pytest
from sqlalchemy import select

from polymarket_insider_tracker.config import ArchiveSettings
from polymarket_insider_tracker.ingestor.archive.enrichment import ArmContext, BudgetLedger
from polymarket_insider_tracker.ingestor.archive.enrichment_arms import (
    _run_receipt_and_fingerprint,
    apply_observation_fingerprint,
    materialize_fully_enriched_after_arms,
)
from polymarket_insider_tracker.storage.models import TradeFeaturesModel
from tests.ingestor.featured_enrichment_harness import memory_factory, stamp, trade_row


def _as_payload_dict(payload: object) -> dict[str, Any]:
    assert isinstance(payload, dict)
    return cast(dict[str, Any], payload)


@pytest.mark.asyncio
async def test_pending_receipt_fingerprints_without_live_as_of() -> None:
    engine, factory, _ = await memory_factory()
    ts = stamp()
    async with factory() as session:
        trade = trade_row(observation_id="obs-tf", trade_ts=ts)
        session.add(trade)
        await session.flush()
        archive = ArchiveSettings(ARCHIVE_ENABLED=True, ARCHIVE_FEATURING_ENABLED=True)
        context = ArmContext(
            session=session,
            trade=trade,
            archive=archive,
            ledger=BudgetLedger.from_settings(archive),
        )
        status = await _run_receipt_and_fingerprint(context)
        assert status == "pending"
        assert trade.fill_fingerprint is not None
        rows = (
            (
                await session.execute(
                    select(TradeFeaturesModel).where(TradeFeaturesModel.observation_id == "obs-tf")
                )
            )
            .scalars()
            .all()
        )
        assert rows == []
    await engine.dispose()


@pytest.mark.asyncio
async def test_ok_receipt_live_as_of_immutable() -> None:
    engine, factory, _ = await memory_factory()
    ts = stamp()
    async with factory() as session:
        trade = trade_row(observation_id="obs-ok", trade_ts=ts)
        session.add(trade)
        await session.flush()
        archive = ArchiveSettings(ARCHIVE_ENABLED=True, ARCHIVE_FEATURING_ENABLED=True)
        context = ArmContext(
            session=session,
            trade=trade,
            archive=archive,
            ledger=BudgetLedger.from_settings(archive),
        )
        trade.receipt_status = "ok"
        await apply_observation_fingerprint(context, receipt_status="ok")
        first = (
            await session.execute(
                select(TradeFeaturesModel).where(TradeFeaturesModel.observation_id == "obs-ok")
            )
        ).scalar_one()
        assert first.order_as_of_contract == "live_as_of"
        first_payload = _as_payload_dict(first.payload)
        assert first_payload.get("strength") == "weak"
        assert "core" in first_payload
        trade.log_index = 1
        await apply_observation_fingerprint(context, receipt_status="ok")
        await materialize_fully_enriched_after_arms(context)
        rows = (
            (
                await session.execute(
                    select(TradeFeaturesModel).where(TradeFeaturesModel.observation_id == "obs-ok")
                )
            )
            .scalars()
            .all()
        )
        by_contract = {row.order_as_of_contract: row for row in rows}
        assert by_contract["live_as_of"].payload == first.payload
        fully = _as_payload_dict(by_contract["fully_enriched"].payload)
        assert fully["strength"] == "strong"
        assert "core" in fully
        assert "useful" in fully
        assert "fields" in fully["useful"]
        assert "hour_et" in fully["useful"]["fields"]
        live_payload = _as_payload_dict(by_contract["live_as_of"].payload)
        assert "useful" in live_payload
        assert trade.fill_fingerprint is not None
    await engine.dispose()


@pytest.mark.asyncio
async def test_post_locator_retry_fully_enriched_idempotent() -> None:
    engine, factory, _ = await memory_factory()
    ts = stamp()
    async with factory() as session:
        trade = trade_row(observation_id="obs-retry", trade_ts=ts)
        session.add(trade)
        await session.flush()
        archive = ArchiveSettings(ARCHIVE_ENABLED=True, ARCHIVE_FEATURING_ENABLED=True)
        context = ArmContext(
            session=session,
            trade=trade,
            archive=archive,
            ledger=BudgetLedger.from_settings(archive),
        )
        trade.receipt_status = "ok"
        await apply_observation_fingerprint(context, receipt_status="ok")
        trade.log_index = 9
        await apply_observation_fingerprint(context, receipt_status="ok")
        await materialize_fully_enriched_after_arms(context)
        await materialize_fully_enriched_after_arms(context)
        rows = (
            (
                await session.execute(
                    select(TradeFeaturesModel).where(
                        TradeFeaturesModel.observation_id == "obs-retry"
                    )
                )
            )
            .scalars()
            .all()
        )
        assert len(rows) == 2
        contracts = {row.order_as_of_contract for row in rows}
        assert contracts == {"live_as_of", "fully_enriched"}
    await engine.dispose()
