"""Tests that the pipeline persists wallet profiles and funding transfers.

The pipeline runs with its real detectors, analyzer, funding tracer, and repositories; only the
Polygon RPC (``FakeEth``), Redis (``fakeredis``), and the database engine (in-memory SQLite) are
substituted.
"""

from __future__ import annotations

import logging
from decimal import Decimal

import pytest
from fakeredis import FakeAsyncRedis
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker

from polymarket_insider_tracker.config import Settings
from polymarket_insider_tracker.ingestor.models import MarketMetadata, Token, TradeEvent
from polymarket_insider_tracker.profiler.funding import USDC_BRIDGED
from polymarket_insider_tracker.storage.database import DatabaseManager
from polymarket_insider_tracker.storage.models import FundingTransferModel, WalletProfileModel
from tests.fakes import FakeEth, TransferLogIndex, make_test_settings, transfer_log, wire_pipeline
from tests.integration._journey_harness import make_sample_trade_event

WALLET = "0x" + "b" * 40
FUNDER = "0x" + "d" * 40
FUNDING_TX_HASH = "0x" + "e" * 64
CHAIN_HEAD = 12_400_000
UNREACHABLE_DATABASE_URL = "postgresql+psycopg://tracker:unused@127.0.0.1:1/unreachable"


@pytest.fixture
def test_settings() -> Settings:
    """Create concrete test settings."""
    return make_test_settings()


@pytest.fixture
def sample_trade() -> TradeEvent:
    """Create a sample trade event."""
    return make_sample_trade_event()


@pytest.fixture
def mainstream_market(sample_trade: TradeEvent) -> MarketMetadata:
    return MarketMetadata(
        condition_id=sample_trade.market_id,
        question="Test Market",
        description="",
        tokens=(Token(token_id=sample_trade.asset_id, outcome="Yes", price=Decimal("0.65")),),
        category="politics",
    )


@pytest.fixture
def funded_chain() -> TransferLogIndex:
    """On-chain history with one USDC transfer from ``FUNDER`` into the traded wallet."""
    index = TransferLogIndex()
    index.add_transfer(
        USDC_BRIDGED,
        transfer_log(
            from_address=FUNDER,
            to_address=WALLET,
            amount=5_000_000_000,
            tx_hash=FUNDING_TX_HASH,
            block_number=12_345_678,
        ),
    )
    return index


def _fresh_wallet_eth(chain: TransferLogIndex | None = None) -> FakeEth:
    """A Polygon RPC that reports a two-transaction wallet, which the analyzer deems fresh."""
    return FakeEth(transaction_count=2, block_number=CHAIN_HEAD, logs=chain)


async def _wallet_rows(engine: AsyncEngine) -> list[WalletProfileModel]:
    async with async_sessionmaker(bind=engine, expire_on_commit=False)() as session:
        return list((await session.execute(select(WalletProfileModel))).scalars().all())


async def _funding_rows(engine: AsyncEngine) -> list[FundingTransferModel]:
    async with async_sessionmaker(bind=engine, expire_on_commit=False)() as session:
        return list((await session.execute(select(FundingTransferModel))).scalars().all())


@pytest.mark.parametrize("trace_funding", [False, True])
async def test_empty_funding_reports_zero_transfers(
    trace_funding: bool,
    fake_redis: FakeAsyncRedis,
    db_manager: DatabaseManager,
    sample_trade: TradeEvent,
    mainstream_market: MarketMetadata,
    caplog: pytest.LogCaptureFixture,
) -> None:
    # Arrange
    pipeline = await wire_pipeline(
        make_test_settings(),
        redis=fake_redis,
        eth=_fresh_wallet_eth(),
        market=mainstream_market,
        db_manager=db_manager,
        trace_funding=trace_funding,
    )
    caplog.set_level(logging.DEBUG, logger="polymarket_insider_tracker.pipeline")

    # Act
    await pipeline.process_trade(sample_trade)

    # Assert
    assert any(
        record.getMessage()
        == f"Persisted wallet profile and 0 funding transfers for {WALLET[:10]}..."
        for record in caplog.records
    )


class TestPipelinePersistence:
    """Tests that the pipeline persists wallet and funding data to the database."""

    async def test_on_trade_persists_wallet_profile_check_1(
        self,
        test_settings: Settings,
        fake_redis: FakeAsyncRedis,
        db_manager: DatabaseManager,
        async_engine: AsyncEngine,
        sample_trade: TradeEvent,
        mainstream_market: MarketMetadata,
    ) -> None:
        """When a fresh wallet signal fires, the wallet profile is written to wallet_profiles."""
        # Arrange
        pipeline = await wire_pipeline(
            test_settings,
            redis=fake_redis,
            eth=_fresh_wallet_eth(),
            market=mainstream_market,
            db_manager=db_manager,
        )

        # Act
        await pipeline.process_trade(sample_trade)

        rows = await _wallet_rows(async_engine)
        # Assert
        assert [(row.address, row.nonce, row.is_fresh) for row in rows] == [(WALLET, 2, True)]

    async def test_on_trade_persists_wallet_profile_check_2(
        self,
        test_settings: Settings,
        fake_redis: FakeAsyncRedis,
        db_manager: DatabaseManager,
        sample_trade: TradeEvent,
        mainstream_market: MarketMetadata,
    ) -> None:
        """When a fresh wallet signal fires, the wallet profile is written to wallet_profiles."""
        # Arrange
        pipeline = await wire_pipeline(
            test_settings,
            redis=fake_redis,
            eth=_fresh_wallet_eth(),
            market=mainstream_market,
            db_manager=db_manager,
        )

        # Act
        await pipeline.process_trade(sample_trade)

        # Assert
        assert pipeline.stats.signals_generated == 1

    async def test_persists_wallet_without_a_funding_tracer_check_1(
        self,
        test_settings: Settings,
        fake_redis: FakeAsyncRedis,
        db_manager: DatabaseManager,
        sample_trade: TradeEvent,
        mainstream_market: MarketMetadata,
        funded_chain: TransferLogIndex,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """Guard the explicitly initialized transfer count when no tracer is configured."""
        # Arrange
        pipeline = await wire_pipeline(
            test_settings,
            redis=fake_redis,
            eth=_fresh_wallet_eth(funded_chain),
            market=mainstream_market,
            db_manager=db_manager,
            trace_funding=False,
        )

        # Act
        with caplog.at_level(logging.WARNING):
            await pipeline.process_trade(sample_trade)

        # Assert
        assert "Failed to persist wallet/funding data" not in caplog.text

    async def test_persists_wallet_without_a_funding_tracer_check_2(
        self,
        test_settings: Settings,
        fake_redis: FakeAsyncRedis,
        db_manager: DatabaseManager,
        async_engine: AsyncEngine,
        sample_trade: TradeEvent,
        mainstream_market: MarketMetadata,
        funded_chain: TransferLogIndex,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """Guard the explicitly initialized transfer count when no tracer is configured."""
        # Arrange
        pipeline = await wire_pipeline(
            test_settings,
            redis=fake_redis,
            eth=_fresh_wallet_eth(funded_chain),
            market=mainstream_market,
            db_manager=db_manager,
            trace_funding=False,
        )

        # Act
        with caplog.at_level(logging.WARNING):
            await pipeline.process_trade(sample_trade)

        rows = await _wallet_rows(async_engine)
        # Assert
        assert [row.address for row in rows] == [WALLET]

    async def test_persists_wallet_without_a_funding_tracer_check_3(
        self,
        test_settings: Settings,
        fake_redis: FakeAsyncRedis,
        db_manager: DatabaseManager,
        async_engine: AsyncEngine,
        sample_trade: TradeEvent,
        mainstream_market: MarketMetadata,
        funded_chain: TransferLogIndex,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """Guard the explicitly initialized transfer count when no tracer is configured."""
        # Arrange
        pipeline = await wire_pipeline(
            test_settings,
            redis=fake_redis,
            eth=_fresh_wallet_eth(funded_chain),
            market=mainstream_market,
            db_manager=db_manager,
            trace_funding=False,
        )

        # Act
        with caplog.at_level(logging.WARNING):
            await pipeline.process_trade(sample_trade)

        # Assert
        assert await _funding_rows(async_engine) == []

    async def test_on_trade_persists_funding_transfers_check_1(
        self,
        test_settings: Settings,
        fake_redis: FakeAsyncRedis,
        db_manager: DatabaseManager,
        async_engine: AsyncEngine,
        sample_trade: TradeEvent,
        mainstream_market: MarketMetadata,
        funded_chain: TransferLogIndex,
    ) -> None:
        """When a fresh wallet signal fires, traced funding transfers are written."""
        # Arrange
        pipeline = await wire_pipeline(
            test_settings,
            redis=fake_redis,
            eth=_fresh_wallet_eth(funded_chain),
            market=mainstream_market,
            db_manager=db_manager,
        )

        # Act
        await pipeline.process_trade(sample_trade)

        rows = await _funding_rows(async_engine)
        # The tracer stores ``transactionHash.hex()``, which is bare hex without a ``0x`` prefix.
        # Assert
        assert [(row.from_address, row.to_address, row.token, row.tx_hash) for row in rows] == [
            (FUNDER, WALLET, "USDC", FUNDING_TX_HASH.removeprefix("0x"))
        ]

    async def test_on_trade_persists_funding_transfers_check_2(
        self,
        test_settings: Settings,
        fake_redis: FakeAsyncRedis,
        db_manager: DatabaseManager,
        async_engine: AsyncEngine,
        sample_trade: TradeEvent,
        mainstream_market: MarketMetadata,
        funded_chain: TransferLogIndex,
    ) -> None:
        """When a fresh wallet signal fires, traced funding transfers are written."""
        # Arrange
        pipeline = await wire_pipeline(
            test_settings,
            redis=fake_redis,
            eth=_fresh_wallet_eth(funded_chain),
            market=mainstream_market,
            db_manager=db_manager,
        )

        # Act
        await pipeline.process_trade(sample_trade)

        rows = await _funding_rows(async_engine)
        # The tracer stores ``transactionHash.hex()``, which is bare hex without a ``0x`` prefix.
        # Assert
        assert rows[0].block_number == 12_345_678

    async def test_on_trade_persists_funding_transfers_check_3(
        self,
        test_settings: Settings,
        fake_redis: FakeAsyncRedis,
        db_manager: DatabaseManager,
        async_engine: AsyncEngine,
        sample_trade: TradeEvent,
        mainstream_market: MarketMetadata,
        funded_chain: TransferLogIndex,
    ) -> None:
        """When a fresh wallet signal fires, traced funding transfers are written."""
        # Arrange
        pipeline = await wire_pipeline(
            test_settings,
            redis=fake_redis,
            eth=_fresh_wallet_eth(funded_chain),
            market=mainstream_market,
            db_manager=db_manager,
        )

        # Act
        await pipeline.process_trade(sample_trade)

        rows = await _funding_rows(async_engine)
        # The tracer stores ``transactionHash.hex()``, which is bare hex without a ``0x`` prefix.
        # Assert
        assert rows[0].amount == Decimal("5000000000")

    async def test_no_persistence_without_fresh_signal_check_1(
        self,
        test_settings: Settings,
        fake_redis: FakeAsyncRedis,
        db_manager: DatabaseManager,
        async_engine: AsyncEngine,
        sample_trade: TradeEvent,
        mainstream_market: MarketMetadata,
        funded_chain: TransferLogIndex,
    ) -> None:
        """No rows are written when the wallet is not fresh."""
        # Arrange
        pipeline = await wire_pipeline(
            test_settings,
            redis=fake_redis,
            eth=FakeEth(transaction_count=100, block_number=CHAIN_HEAD, logs=funded_chain),
            market=mainstream_market,
            db_manager=db_manager,
        )

        # Act
        await pipeline.process_trade(sample_trade)

        # Assert
        assert await _wallet_rows(async_engine) == []

    async def test_no_persistence_without_fresh_signal_check_2(
        self,
        test_settings: Settings,
        fake_redis: FakeAsyncRedis,
        db_manager: DatabaseManager,
        async_engine: AsyncEngine,
        sample_trade: TradeEvent,
        mainstream_market: MarketMetadata,
        funded_chain: TransferLogIndex,
    ) -> None:
        """No rows are written when the wallet is not fresh."""
        # Arrange
        pipeline = await wire_pipeline(
            test_settings,
            redis=fake_redis,
            eth=FakeEth(transaction_count=100, block_number=CHAIN_HEAD, logs=funded_chain),
            market=mainstream_market,
            db_manager=db_manager,
        )

        # Act
        await pipeline.process_trade(sample_trade)

        # Assert
        assert await _funding_rows(async_engine) == []

    async def test_no_persistence_without_fresh_signal_check_3(
        self,
        test_settings: Settings,
        fake_redis: FakeAsyncRedis,
        db_manager: DatabaseManager,
        sample_trade: TradeEvent,
        mainstream_market: MarketMetadata,
        funded_chain: TransferLogIndex,
    ) -> None:
        """No rows are written when the wallet is not fresh."""
        # Arrange
        pipeline = await wire_pipeline(
            test_settings,
            redis=fake_redis,
            eth=FakeEth(transaction_count=100, block_number=CHAIN_HEAD, logs=funded_chain),
            market=mainstream_market,
            db_manager=db_manager,
        )

        # Act
        await pipeline.process_trade(sample_trade)

        # Assert
        assert pipeline.stats.signals_generated == 0

    async def test_persistence_failure_does_not_break_pipeline_check_1(
        self,
        test_settings: Settings,
        fake_redis: FakeAsyncRedis,
        sample_trade: TradeEvent,
        mainstream_market: MarketMetadata,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """An unreachable database is observable and never crashes trade processing.

        The wallet/funding write failure is logged; the risk-assessment write failure
        is additionally counted and surfaced as last_error (pipeline-lifecycle §5,
        FR-013) while processing continues.
        """
        # Arrange
        unreachable_db = DatabaseManager(UNREACHABLE_DATABASE_URL, async_mode=True)
        pipeline = await wire_pipeline(
            test_settings,
            redis=fake_redis,
            eth=_fresh_wallet_eth(),
            market=mainstream_market,
            db_manager=unreachable_db,
        )

        # Act
        try:
            with caplog.at_level(logging.WARNING):
                await pipeline.process_trade(sample_trade)
        finally:
            await unreachable_db.dispose_async()

        # Assert
        assert "Failed to persist wallet/funding data" in caplog.text

    async def test_persistence_failure_does_not_break_pipeline_check_2(
        self,
        test_settings: Settings,
        fake_redis: FakeAsyncRedis,
        sample_trade: TradeEvent,
        mainstream_market: MarketMetadata,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """An unreachable database is observable and never crashes trade processing.

        The wallet/funding write failure is logged; the risk-assessment write failure
        is additionally counted and surfaced as last_error (pipeline-lifecycle §5,
        FR-013) while processing continues.
        """
        # Arrange
        unreachable_db = DatabaseManager(UNREACHABLE_DATABASE_URL, async_mode=True)
        pipeline = await wire_pipeline(
            test_settings,
            redis=fake_redis,
            eth=_fresh_wallet_eth(),
            market=mainstream_market,
            db_manager=unreachable_db,
        )

        # Act
        try:
            with caplog.at_level(logging.WARNING):
                await pipeline.process_trade(sample_trade)
        finally:
            await unreachable_db.dispose_async()

        # Assert
        assert "Failed to persist risk assessment" in caplog.text

    async def test_persistence_failure_does_not_break_pipeline_check_3(
        self,
        test_settings: Settings,
        fake_redis: FakeAsyncRedis,
        sample_trade: TradeEvent,
        mainstream_market: MarketMetadata,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """An unreachable database is observable and never crashes trade processing.

        The wallet/funding write failure is logged; the risk-assessment write failure
        is additionally counted and surfaced as last_error (pipeline-lifecycle §5,
        FR-013) while processing continues.
        """
        # Arrange
        unreachable_db = DatabaseManager(UNREACHABLE_DATABASE_URL, async_mode=True)
        pipeline = await wire_pipeline(
            test_settings,
            redis=fake_redis,
            eth=_fresh_wallet_eth(),
            market=mainstream_market,
            db_manager=unreachable_db,
        )

        # Act
        try:
            with caplog.at_level(logging.WARNING):
                await pipeline.process_trade(sample_trade)
        finally:
            await unreachable_db.dispose_async()

        # Assert
        assert pipeline.stats.trades_processed == 1

    async def test_persistence_failure_does_not_break_pipeline_check_4(
        self,
        test_settings: Settings,
        fake_redis: FakeAsyncRedis,
        sample_trade: TradeEvent,
        mainstream_market: MarketMetadata,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """An unreachable database is observable and never crashes trade processing.

        The wallet/funding write failure is logged; the risk-assessment write failure
        is additionally counted and surfaced as last_error (pipeline-lifecycle §5,
        FR-013) while processing continues.
        """
        # Arrange
        unreachable_db = DatabaseManager(UNREACHABLE_DATABASE_URL, async_mode=True)
        pipeline = await wire_pipeline(
            test_settings,
            redis=fake_redis,
            eth=_fresh_wallet_eth(),
            market=mainstream_market,
            db_manager=unreachable_db,
        )

        # Act
        try:
            with caplog.at_level(logging.WARNING):
                await pipeline.process_trade(sample_trade)
        finally:
            await unreachable_db.dispose_async()

        # Assert
        assert pipeline.stats.errors == 1

    async def test_persistence_failure_does_not_break_pipeline_check_5(
        self,
        test_settings: Settings,
        fake_redis: FakeAsyncRedis,
        sample_trade: TradeEvent,
        mainstream_market: MarketMetadata,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """An unreachable database is observable and never crashes trade processing.

        The wallet/funding write failure is logged; the risk-assessment write failure
        is additionally counted and surfaced as last_error (pipeline-lifecycle §5,
        FR-013) while processing continues.
        """
        # Arrange
        unreachable_db = DatabaseManager(UNREACHABLE_DATABASE_URL, async_mode=True)
        pipeline = await wire_pipeline(
            test_settings,
            redis=fake_redis,
            eth=_fresh_wallet_eth(),
            market=mainstream_market,
            db_manager=unreachable_db,
        )

        # Act
        try:
            with caplog.at_level(logging.WARNING):
                await pipeline.process_trade(sample_trade)
        finally:
            await unreachable_db.dispose_async()

        # Assert
        assert "Failed to persist risk assessment" in (pipeline.stats.last_error or "")

    async def test_duplicate_funding_transfers_are_skipped_check_1(
        self,
        test_settings: Settings,
        fake_redis: FakeAsyncRedis,
        db_manager: DatabaseManager,
        async_engine: AsyncEngine,
        sample_trade: TradeEvent,
        mainstream_market: MarketMetadata,
        funded_chain: TransferLogIndex,
    ) -> None:
        """Processing the same trade twice should not duplicate funding transfer rows."""
        # Arrange
        pipeline = await wire_pipeline(
            test_settings,
            redis=fake_redis,
            eth=_fresh_wallet_eth(funded_chain),
            market=mainstream_market,
            db_manager=db_manager,
        )

        # Act
        await pipeline.process_trade(sample_trade)
        await pipeline.process_trade(sample_trade)

        # Assert
        assert len(await _funding_rows(async_engine)) == 1

    async def test_duplicate_funding_transfers_are_skipped_check_2(
        self,
        test_settings: Settings,
        fake_redis: FakeAsyncRedis,
        db_manager: DatabaseManager,
        async_engine: AsyncEngine,
        sample_trade: TradeEvent,
        mainstream_market: MarketMetadata,
        funded_chain: TransferLogIndex,
    ) -> None:
        """Processing the same trade twice should not duplicate funding transfer rows."""
        # Arrange
        pipeline = await wire_pipeline(
            test_settings,
            redis=fake_redis,
            eth=_fresh_wallet_eth(funded_chain),
            market=mainstream_market,
            db_manager=db_manager,
        )

        # Act
        await pipeline.process_trade(sample_trade)
        await pipeline.process_trade(sample_trade)

        # Assert
        assert len(await _wallet_rows(async_engine)) == 1

    async def test_duplicate_funding_transfers_are_skipped_check_3(
        self,
        test_settings: Settings,
        fake_redis: FakeAsyncRedis,
        db_manager: DatabaseManager,
        sample_trade: TradeEvent,
        mainstream_market: MarketMetadata,
        funded_chain: TransferLogIndex,
    ) -> None:
        """Processing the same trade twice should not duplicate funding transfer rows."""
        # Arrange
        pipeline = await wire_pipeline(
            test_settings,
            redis=fake_redis,
            eth=_fresh_wallet_eth(funded_chain),
            market=mainstream_market,
            db_manager=db_manager,
        )

        # Act
        await pipeline.process_trade(sample_trade)
        await pipeline.process_trade(sample_trade)

        # Assert
        assert pipeline.stats.errors == 0


async def test_wallet_profile_persists_native_balance(
    fake_redis: FakeAsyncRedis,
    db_manager: DatabaseManager,
    async_engine: AsyncEngine,
    sample_trade: TradeEvent,
    mainstream_market: MarketMetadata,
) -> None:
    # Arrange
    pipeline = await wire_pipeline(
        make_test_settings(),
        redis=fake_redis,
        eth=_fresh_wallet_eth(),
        market=mainstream_market,
        db_manager=db_manager,
    )

    # Act
    await pipeline.process_trade(sample_trade)
    rows = await _wallet_rows(async_engine)

    # Assert
    assert [row.matic_balance for row in rows] == [Decimal("1000000000000000000")]


async def test_wallet_persistence_failure_identifies_address_and_reason(
    fake_redis: FakeAsyncRedis,
    db_manager: DatabaseManager,
    sample_trade: TradeEvent,
    mainstream_market: MarketMetadata,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    # Arrange
    from polymarket_insider_tracker.storage.repos import WalletRepository

    async def fail_upsert(*_args: object, **_kwargs: object) -> None:
        raise RuntimeError("wallet insert unavailable")

    monkeypatch.setattr(WalletRepository, "upsert", fail_upsert)
    pipeline = await wire_pipeline(
        make_test_settings(),
        redis=fake_redis,
        eth=_fresh_wallet_eth(),
        market=mainstream_market,
        db_manager=db_manager,
    )

    # Act
    with caplog.at_level(logging.WARNING, logger="polymarket_insider_tracker.pipeline"):
        await pipeline.process_trade(sample_trade)

    # Assert
    assert any(
        record.getMessage()
        == f"Failed to persist wallet/funding data for {WALLET}: wallet insert unavailable"
        for record in caplog.records
    )


async def test_wallet_profile_persists_usdc_balance(
    fake_redis: FakeAsyncRedis,
    db_manager: DatabaseManager,
    async_engine: AsyncEngine,
    sample_trade: TradeEvent,
    mainstream_market: MarketMetadata,
) -> None:
    # Arrange
    pipeline = await wire_pipeline(
        make_test_settings(),
        redis=fake_redis,
        eth=_fresh_wallet_eth(),
        market=mainstream_market,
        db_manager=db_manager,
    )

    # Act
    await pipeline.process_trade(sample_trade)
    rows = await _wallet_rows(async_engine)

    # Assert
    assert [row.usdc_balance for row in rows] == [Decimal("5000000")]


async def test_wallet_profile_persists_first_seen_timestamp(
    fake_redis: FakeAsyncRedis,
    db_manager: DatabaseManager,
    async_engine: AsyncEngine,
    sample_trade: TradeEvent,
    mainstream_market: MarketMetadata,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Arrange
    from datetime import UTC, datetime

    from polymarket_insider_tracker.profiler.analyzer import WalletAnalyzer
    from polymarket_insider_tracker.profiler.models import WalletProfile

    first_seen = datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)
    profile = WalletProfile(
        address=WALLET,
        nonce=2,
        first_seen=first_seen,
        age_hours=1.5,
        is_fresh=True,
        total_tx_count=2,
        matic_balance=Decimal("1"),
        usdc_balance=Decimal("5"),
        fresh_threshold=5,
    )

    async def fixed_profile(*_args: object, **_kwargs: object) -> WalletProfile:
        return profile

    monkeypatch.setattr(WalletAnalyzer, "analyze", fixed_profile)
    pipeline = await wire_pipeline(
        make_test_settings(),
        redis=fake_redis,
        eth=_fresh_wallet_eth(),
        market=mainstream_market,
        db_manager=db_manager,
    )

    # Act
    await pipeline.process_trade(sample_trade)
    rows = await _wallet_rows(async_engine)

    # Assert
    assert [row.first_seen_at for row in rows] == [first_seen.replace(tzinfo=None)]
