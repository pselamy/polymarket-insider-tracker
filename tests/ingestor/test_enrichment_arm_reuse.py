"""Shared-arm reuse: funding/hydrate by proxy; receipt RPC cached per tx."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import timedelta
from decimal import Decimal

import pytest
from eth_abi.abi import encode as abi_encode

from polymarket_insider_tracker.config import ArchiveSettings
from polymarket_insider_tracker.ingestor.archive.enrichment import (
    ArmContext,
    BudgetLedger,
    enrich_work_item,
)
from polymarket_insider_tracker.ingestor.archive.enrichment_arms import (
    default_arm_runners,
    run_receipt_arm,
)
from polymarket_insider_tracker.ingestor.archive.receipt_decode import (
    ORDER_FILLED_V2_TOPIC0,
    caching_receipt_fetcher,
)
from polymarket_insider_tracker.storage.models import EnrichmentWorkItemModel
from tests.ingestor.featured_enrichment_harness import memory_factory, stamp, trade_row

_TOKEN = 4242
_WALLET_A = "0xabc0000000000000000000000000000000000001"
_WALLET_B = "0xdef0000000000000000000000000000000000002"


def _pad_addr(addr: str) -> str:
    return "0x" + addr.lower().replace("0x", "").rjust(64, "0")


def _v2_log(*, maker: str, taker: str, side: int, log_index: int) -> dict[str, object]:
    data = abi_encode(
        ["uint8", "uint256", "uint256", "uint256", "uint256", "bytes32", "bytes32"],
        [side, _TOKEN, 100, 50, 0, b"\x00" * 32, b"\x00" * 32],
    )
    return {
        "topics": [
            ORDER_FILLED_V2_TOPIC0,
            "0x" + "11" * 32,
            _pad_addr(maker),
            _pad_addr(taker),
        ],
        "data": "0x" + data.hex(),
        "logIndex": log_index,
        "blockNumber": 99,
    }


def _shared_tx_receipt() -> dict[str, object]:
    # One fill per wallet/token (avoid multi-match → partial).
    exchange = "0xe111180000d2663c0091e4f400237545b87b996b"
    return {
        "blockNumber": 99,
        "logs": [
            _v2_log(maker=_WALLET_A, taker=exchange, side=0, log_index=1),
            _v2_log(maker=_WALLET_B, taker=exchange, side=1, log_index=2),
        ],
    }


@pytest.mark.asyncio
async def test_second_leg_decodes_from_cached_receipt_without_second_rpc() -> None:
    engine, factory, _ = await memory_factory()
    ts = stamp()
    calls = {"n": 0}

    async def inner(_tx: str) -> Mapping[str, object]:
        calls["n"] += 1
        return _shared_tx_receipt()

    fetcher = caching_receipt_fetcher(inner)
    archive = ArchiveSettings(ARCHIVE_ENABLED=True, ARCHIVE_FEATURING_ENABLED=True)
    async with factory() as session:
        trade_a = trade_row(
            observation_id="obs-a",
            trade_ts=ts,
            wallet=_WALLET_A,
            token_id=str(_TOKEN),
            price="0.4",
        )
        trade_b = trade_row(
            observation_id="obs-b",
            trade_ts=ts,
            wallet=_WALLET_B,
            token_id=str(_TOKEN),
            price="0.6",
            size="5000",
        )
        session.add(trade_a)
        session.add(trade_b)
        await session.flush()
        ctx_a = ArmContext(
            session=session,
            trade=trade_a,
            archive=archive,
            ledger=BudgetLedger.from_settings(archive),
            fetch_receipt=fetcher,
        )
        ctx_b = ArmContext(
            session=session,
            trade=trade_b,
            archive=archive,
            ledger=BudgetLedger.from_settings(archive),
            fetch_receipt=fetcher,
        )
        assert await run_receipt_arm(ctx_a) == "ok"
        assert trade_a.onchain_direction == "buy"
        assert trade_a.log_index == 1
        assert ctx_a.ledger.rpc_used == 1
        assert await run_receipt_arm(ctx_b) == "ok"
        assert trade_b.onchain_direction == "sell"
        assert trade_b.log_index == 2
        assert ctx_b.ledger.rpc_used == 0
        assert calls["n"] == 1
        assert fetcher.rpc_fetches == 1
    await engine.dispose()


@pytest.mark.asyncio
async def test_same_proxy_reuses_funding_and_hydrate_status() -> None:
    engine, factory, _ = await memory_factory()
    ts = stamp()
    later = ts + timedelta(minutes=1)
    calls = {"funding": 0, "hydrate": 0}

    async def funding_count(context: object) -> str:
        from datetime import UTC, datetime

        from polymarket_insider_tracker.storage.models import ProxyFundingModel

        calls["funding"] += 1
        arm = context
        arm.session.add(
            ProxyFundingModel(
                proxy_wallet=arm.trade.proxy_wallet,
                known_at=datetime.now(UTC),
                funding_lookup_status="hit",
                funding_source="transfer_logs",
                owner_address=None,
                wallet_type=None,
                wallet_created_at=None,
                first_funding_exact=False,
                payload={
                    "writer": "transfer_logs",
                    "writer_schema": "transfer_logs_v3",
                    "inbound_count": 0,
                    "truncated": False,
                    "pruned": False,
                    "genesis_bound": None,
                    "creation_block": None,
                    "covered_from_block": None,
                    "creation_in_window": False,
                    "creation_reason": "no_code_at_head",
                    "exactness_reason": "missing_wallet_created_at",
                },
            )
        )
        await arm.session.flush()
        return "hit"

    async def hydrate_count(context: object) -> str:
        from datetime import UTC, datetime

        from polymarket_insider_tracker.storage.models import ArchiveWalletModel

        calls["hydrate"] += 1
        arm = context  # ArmContext
        arm.session.add(
            ArchiveWalletModel(
                proxy_wallet=arm.trade.proxy_wallet,
                known_at=datetime.now(UTC),
                wallet_hydrate_status="hit",
                lifetime_is_first_trade=False,
                payload={
                    "source": "data_api_v2",
                    "trade_count": 3,
                    "market_count": 1,
                    "first_trade_ts": int(arm.trade.trade_ts.timestamp()) - 3600,
                    "resolved_bets": 0,
                    "wins": 0,
                    "expected_wins": 0.0,
                    "last_trade_ts": None,
                    "lifetime_volume_usdc": 0.0,
                    "realized_pnl_sum": 0.0,
                    "cost_basis_sum": 0.0,
                    "closed_sort": "timestamp_asc",
                    "truncated": False,
                },
                event_horizon_at=arm.trade.trade_ts,
            )
        )
        await arm.session.flush()
        return "hit"

    async with factory() as session:
        from tests.ingestor.featured_enrichment_harness import market_row

        session.add(market_row(condition_id="cond-1", known_at=ts - timedelta(hours=1)))
        session.add(trade_row(observation_id="obs-p1", trade_ts=ts, wallet="0xsame"))
        session.add(
            trade_row(
                observation_id="obs-p2",
                trade_ts=later,
                wallet="0xsame",
                tx="0xdef",
            )
        )
        await session.flush()
        archive = ArchiveSettings(ARCHIVE_ENABLED=True, ARCHIVE_FEATURING_ENABLED=True)
        runners = default_arm_runners()
        runners["funding"] = funding_count  # type: ignore[assignment]
        runners["hydrate"] = hydrate_count  # type: ignore[assignment]
        for obs, when in (("obs-p1", ts), ("obs-p2", later)):
            work = EnrichmentWorkItemModel(
                observation_id=obs,
                trade_ts=when,
                enrichment_budget_version="b.v1",
                status="claimed",
                trigger="insert_time",
                enqueued_at=when,
            )
            session.add(work)
            await session.flush()
            result = await enrich_work_item(session, work, archive=archive, runners=runners)
            assert result.statuses["funding"] == "hit"
            assert result.statuses["hydrate"] == "hit"
        assert calls["funding"] == 1
        assert calls["hydrate"] == 1
    await engine.dispose()


@pytest.mark.asyncio
async def test_hit_missing_first_trade_blocks_sibling_hydrate_reuse() -> None:
    """S-027: sibling hit reuse must not skip upgrade of null lifetime_is_first_trade."""
    engine, factory, _ = await memory_factory()
    ts = stamp()
    later = ts + timedelta(minutes=1)
    calls = {"hydrate": 0}

    async def hydrate_count(context: object) -> str:
        from datetime import UTC, datetime

        from polymarket_insider_tracker.storage.models import ArchiveWalletModel

        calls["hydrate"] += 1
        arm = context
        first = None if calls["hydrate"] == 1 else False
        arm.session.add(
            ArchiveWalletModel(
                proxy_wallet=arm.trade.proxy_wallet,
                known_at=datetime.now(UTC),
                wallet_hydrate_status="hit",
                lifetime_is_first_trade=first,
                payload={
                    "source": "data_api_v2",
                    "trade_count": 2,
                    "market_count": 1,
                    "first_trade_ts": int(arm.trade.trade_ts.timestamp()) - 60,
                    "resolved_bets": 0,
                    "wins": 0,
                    "expected_wins": 0.0,
                    "last_trade_ts": None,
                    "lifetime_volume_usdc": 0.0,
                    "realized_pnl_sum": 0.0,
                    "cost_basis_sum": 0.0,
                    "closed_sort": "timestamp_asc",
                    "truncated": False,
                },
                event_horizon_at=arm.trade.trade_ts,
            )
        )
        await arm.session.flush()
        return "hit"

    async with factory() as session:
        from tests.ingestor.featured_enrichment_harness import market_row

        session.add(market_row(condition_id="cond-1", known_at=ts - timedelta(hours=1)))
        session.add(trade_row(observation_id="obs-h1", trade_ts=ts, wallet="0xhydrate"))
        session.add(
            trade_row(
                observation_id="obs-h2",
                trade_ts=later,
                wallet="0xhydrate",
                tx="0xhydrate2",
            )
        )
        await session.flush()
        archive = ArchiveSettings(ARCHIVE_ENABLED=True, ARCHIVE_FEATURING_ENABLED=True)
        runners = default_arm_runners()
        runners["hydrate"] = hydrate_count  # type: ignore[assignment]
        for obs, when in (("obs-h1", ts), ("obs-h2", later)):
            work = EnrichmentWorkItemModel(
                observation_id=obs,
                trade_ts=when,
                enrichment_budget_version="b.v1",
                status="claimed",
                trigger="insert_time",
                enqueued_at=when,
            )
            session.add(work)
            await session.flush()
            result = await enrich_work_item(session, work, archive=archive, runners=runners)
            assert result.statuses["hydrate"] == "hit"
        assert calls["hydrate"] == 2
    await engine.dispose()


@pytest.mark.asyncio
async def test_partial_truncated_blocks_sibling_hydrate_reuse() -> None:
    """Truncated partial dims must re-walk when a later sibling trades."""
    engine, factory, _ = await memory_factory()
    ts = stamp()
    later = ts + timedelta(minutes=1)
    calls = {"hydrate": 0}

    async def hydrate_count(context: object) -> str:
        from datetime import UTC, datetime

        from polymarket_insider_tracker.storage.models import ArchiveWalletModel

        calls["hydrate"] += 1
        arm = context
        truncated = calls["hydrate"] == 1
        arm.session.add(
            ArchiveWalletModel(
                proxy_wallet=arm.trade.proxy_wallet,
                known_at=datetime.now(UTC),
                wallet_hydrate_status="partial" if truncated else "hit",
                lifetime_is_first_trade=None,
                payload={
                    "source": "data_api_v2",
                    "trade_count": 40 if truncated else 41,
                    "market_count": 5,
                    "first_trade_ts": int(arm.trade.trade_ts.timestamp()) - 3600,
                    "resolved_bets": 0,
                    "wins": 0,
                    "expected_wins": 0.0,
                    "last_trade_ts": None,
                    "lifetime_volume_usdc": 0.0,
                    "realized_pnl_sum": 0.0,
                    "cost_basis_sum": 0.0,
                    "closed_sort": "timestamp_asc",
                    "truncated": truncated,
                },
                event_horizon_at=arm.trade.trade_ts if not truncated else None,
            )
        )
        await arm.session.flush()
        return "partial" if truncated else "hit"

    async with factory() as session:
        from tests.ingestor.featured_enrichment_harness import market_row

        session.add(market_row(condition_id="cond-1", known_at=ts - timedelta(hours=1)))
        session.add(trade_row(observation_id="obs-t1", trade_ts=ts, wallet="0xtrunc"))
        session.add(
            trade_row(
                observation_id="obs-t2",
                trade_ts=later,
                wallet="0xtrunc",
                tx="0xtrunc2",
            )
        )
        await session.flush()
        archive = ArchiveSettings(ARCHIVE_ENABLED=True, ARCHIVE_FEATURING_ENABLED=True)
        runners = default_arm_runners()
        runners["hydrate"] = hydrate_count  # type: ignore[assignment]
        for obs, when in (("obs-t1", ts), ("obs-t2", later)):
            work = EnrichmentWorkItemModel(
                observation_id=obs,
                trade_ts=when,
                enrichment_budget_version="b.v1",
                status="claimed",
                trigger="insert_time",
                enqueued_at=when,
            )
            session.add(work)
            await session.flush()
            result = await enrich_work_item(session, work, archive=archive, runners=runners)
            assert result.statuses["hydrate"] in ("partial", "hit")
        assert calls["hydrate"] == 2
    await engine.dispose()


@pytest.mark.asyncio
async def test_funding_reuses_latest_dim_miss_not_sibling_hit() -> None:
    """S-030: stale sibling trade hit must not stamp when latest dim is miss."""
    engine, factory, _ = await memory_factory()
    ts = stamp()
    later = ts + timedelta(minutes=1)
    calls = {"funding": 0}

    async def funding_should_not_run(context: object) -> str:
        calls["funding"] += 1
        return "hit"

    async with factory() as session:
        from datetime import UTC, datetime

        from polymarket_insider_tracker.storage.models import ProxyFundingModel
        from tests.ingestor.featured_enrichment_harness import market_row

        session.add(market_row(condition_id="cond-1", known_at=ts - timedelta(hours=1)))
        first = trade_row(observation_id="obs-s030-1", trade_ts=ts, wallet="0xs030")
        first.funding_lookup_status = "hit"
        session.add(first)
        session.add(
            ProxyFundingModel(
                proxy_wallet="0xs030",
                known_at=datetime.now(UTC),
                funding_lookup_status="miss",
                funding_source="transfer_logs",
                owner_address=None,
                wallet_type=None,
                wallet_created_at=None,
                first_funding_exact=None,
                payload={
                    "writer": "transfer_logs",
                    "writer_schema": "transfer_logs_v3",
                    "inbound_count": 0,
                    "truncated": False,
                    "pruned": False,
                    "genesis_bound": None,
                    "creation_block": None,
                    "covered_from_block": None,
                    "creation_in_window": False,
                    "creation_reason": "no_code_at_head",
                    "exactness_reason": "missing_wallet_created_at",
                },
            )
        )
        second = trade_row(
            observation_id="obs-s030-2",
            trade_ts=later,
            wallet="0xs030",
            tx="0xs030b",
        )
        session.add(second)
        await session.flush()
        archive = ArchiveSettings(ARCHIVE_ENABLED=True, ARCHIVE_FEATURING_ENABLED=True)
        runners = default_arm_runners()
        runners["funding"] = funding_should_not_run  # type: ignore[assignment]
        work = EnrichmentWorkItemModel(
            observation_id="obs-s030-2",
            trade_ts=later,
            enrichment_budget_version="b.v1",
            status="claimed",
            trigger="insert_time",
            enqueued_at=later,
        )
        session.add(work)
        await session.flush()
        result = await enrich_work_item(session, work, archive=archive, runners=runners)
        assert result.statuses["funding"] == "miss"
        assert calls["funding"] == 0
        await session.refresh(second)
        assert second.funding_lookup_status == "miss"
    await engine.dispose()


@pytest.mark.asyncio
async def test_protocol_funder_blocks_sibling_funding_reuse() -> None:
    """S-028: sibling funding reuse must not keep Polymarket protocol funders."""
    engine, factory, _ = await memory_factory()
    ts = stamp()
    later = ts + timedelta(minutes=1)
    calls = {"funding": 0}
    protocol = "0xc417fd8e9661c0d2120b64a04bb3278c17e99db1"

    async def funding_count(context: object) -> str:
        from datetime import UTC, datetime

        from polymarket_insider_tracker.storage.models import ProxyFundingModel

        calls["funding"] += 1
        arm = context
        funder = protocol if calls["funding"] == 1 else "0x1184d0edb04ad37fa64fd1db0ef33c2819636db6"
        arm.session.add(
            ProxyFundingModel(
                proxy_wallet=arm.trade.proxy_wallet,
                known_at=datetime.now(UTC),
                funding_lookup_status="hit",
                funding_source="transfer_logs",
                owner_address=None,
                wallet_type=None,
                wallet_created_at=None,
                first_funding_exact=False,
                payload={
                    "writer": "transfer_logs",
                    "writer_schema": "transfer_logs_v3",
                    "inbound_count": 1,
                    "first_funder": funder,
                    "last_funder": funder,
                    "truncated": False,
                    "pruned": False,
                    "exactness_reason": "missing_wallet_created_at",
                },
            )
        )
        await arm.session.flush()
        return "hit"

    async with factory() as session:
        from tests.ingestor.featured_enrichment_harness import market_row

        session.add(market_row(condition_id="cond-1", known_at=ts - timedelta(hours=1)))
        session.add(trade_row(observation_id="obs-f1", trade_ts=ts, wallet="0xfund"))
        session.add(
            trade_row(
                observation_id="obs-f2",
                trade_ts=later,
                wallet="0xfund",
                tx="0xfund2",
            )
        )
        await session.flush()
        archive = ArchiveSettings(ARCHIVE_ENABLED=True, ARCHIVE_FEATURING_ENABLED=True)
        runners = default_arm_runners()
        runners["funding"] = funding_count  # type: ignore[assignment]
        for obs, when in (("obs-f1", ts), ("obs-f2", later)):
            work = EnrichmentWorkItemModel(
                observation_id=obs,
                trade_ts=when,
                enrichment_budget_version="b.v1",
                status="claimed",
                trigger="insert_time",
                enqueued_at=when,
            )
            session.add(work)
            await session.flush()
            result = await enrich_work_item(session, work, archive=archive, runners=runners)
            assert result.statuses["funding"] == "hit"
        assert calls["funding"] == 2
    await engine.dispose()


@pytest.mark.asyncio
async def test_status_only_tx_reuse_no_longer_claims_ok_without_direction() -> None:
    """Regression: sibling ok must not stamp this leg ok with null locators."""
    engine, factory, _ = await memory_factory()
    ts = stamp()
    async with factory() as session:
        from tests.ingestor.featured_enrichment_harness import market_row

        session.add(market_row(condition_id="cond-1", known_at=ts - timedelta(hours=1)))
        first = trade_row(
            observation_id="obs-a",
            trade_ts=ts,
            wallet=_WALLET_A,
            token_id=str(_TOKEN),
            receipt_status="ok",
        )
        first.onchain_direction = "buy"
        first.log_index = 1
        first.block_number = 99
        first.fee_usdc = Decimal("0")
        second = trade_row(
            observation_id="obs-b",
            trade_ts=ts,
            wallet=_WALLET_B,
            token_id=str(_TOKEN),
            price="0.6",
        )
        session.add(first)
        session.add(second)
        await session.flush()
        archive = ArchiveSettings(ARCHIVE_ENABLED=True, ARCHIVE_FEATURING_ENABLED=True)
        work = EnrichmentWorkItemModel(
            observation_id="obs-b",
            trade_ts=ts,
            enrichment_budget_version="b.v1",
            status="claimed",
            trigger="insert_time",
            enqueued_at=ts,
        )
        session.add(work)
        await session.flush()
        result = await enrich_work_item(
            session, work, archive=archive, runners=default_arm_runners()
        )
        # No fetcher → pending for this leg; must not inherit sibling ok.
        assert result.statuses["receipt"] == "pending"
        await session.refresh(second)
        assert second.receipt_status == "pending"
        assert second.onchain_direction is None
        assert second.log_index is None
    await engine.dispose()
