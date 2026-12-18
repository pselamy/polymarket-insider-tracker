"""Tests for the FundingTracer module.

The tracer runs against a real ``PolygonClient`` whose JSON-RPC surface is ``FakeEth``; transfer
logs come from a ``TransferLogIndex`` that answers ``eth_getLogs`` by token, recipient, and block
window exactly like a node does.
"""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

import pytest

from polymarket_insider_tracker.profiler._funding_rpc import TransferLogScanner
from polymarket_insider_tracker.profiler.chain import PolygonClient
from polymarket_insider_tracker.profiler.entities import EntityRegistry
from polymarket_insider_tracker.profiler.entity_data import EntityType
from polymarket_insider_tracker.profiler.funding import (
    DEFAULT_CHUNK_SIZE_BLOCKS,
    DEFAULT_MAX_LOOKBACK_BLOCKS,
    TRANSFER_EVENT_SIGNATURE,
    USDC_BRIDGED,
    USDC_NATIVE,
    FundingTracer,
)
from polymarket_insider_tracker.profiler.models import FundingChain, FundingTransfer
from tests.fakes import FakeEth, TransferLogIndex
from tests.profiler.funding_support import (
    CHAIN_HEAD,
    PRUNED_HISTORY_ERROR,
    TEST_SOURCE,
    TEST_WALLET,
    polygon_client_on,
    transfer_to,
)

# Test addresses
BINANCE_HOT_WALLET = "0x28c6c06298d514db089934071355e5743bf21d60"


def _tracer(logs: TransferLogIndex, *, block_number: int = CHAIN_HEAD) -> FundingTracer:
    return _polygon_tracer(FakeEth(block_number=block_number, logs=logs))


def _scanner(logs: TransferLogIndex, *, block_number: int = CHAIN_HEAD) -> TransferLogScanner:
    return TransferLogScanner(polygon_client_on(FakeEth(block_number=block_number, logs=logs)))


def _polygon_tracer(eth: FakeEth, *, fallback: FakeEth | None = None) -> FundingTracer:
    return FundingTracer(polygon_client_on(eth, fallback=fallback))


def _path_logs(wallets: list[str]) -> TransferLogIndex:
    logs = TransferLogIndex()
    for index, (target, source) in enumerate(zip(wallets, wallets[1:], strict=False)):
        logs.add_transfer(
            USDC_BRIDGED,
            transfer_to(target, source, block_number=CHAIN_HEAD - index, seed=index),
        )
    return logs


def _tracer_for_path(wallets: list[str]) -> FundingTracer:
    return _tracer(_path_logs(wallets))


class _TraceFailingTracer(FundingTracer):
    """A tracer whose ``trace`` raises for one address and defers to the real trace otherwise."""

    def __init__(self, polygon_client: PolygonClient, failing_address: str) -> None:
        super().__init__(polygon_client)
        self._failing_address = failing_address

    async def trace(self, address: str, max_hops: int | None = None) -> FundingChain:
        if address == self._failing_address:
            raise ValueError("Test error")
        return await super().trace(address, max_hops=max_hops)


@pytest.fixture
def entity_registry() -> EntityRegistry:
    """Create an EntityRegistry with default entities."""
    return EntityRegistry()


@pytest.fixture
def polygon_client() -> PolygonClient:
    """A Polygon client over a chain with no transfer history."""
    return polygon_client_on(FakeEth(block_number=CHAIN_HEAD))


@pytest.fixture
def funding_tracer(polygon_client: PolygonClient, entity_registry: EntityRegistry) -> FundingTracer:
    """Create a FundingTracer over the empty chain."""
    return FundingTracer(polygon_client=polygon_client, entity_registry=entity_registry, max_hops=3)


async def _queried_tokens(**tracer_options: Any) -> list[str]:
    """The token contracts a first-transfer lookup for the test wallet scanned, in order."""
    logs = TransferLogIndex()
    tracer = FundingTracer(polygon_client_on(FakeEth(logs=logs)), **tracer_options)
    await tracer.get_first_usdc_transfer(TEST_WALLET)
    return list(dict.fromkeys(query.address.lower() for query in logs.queries))


class TestFundingTracerInit:
    """Tests for FundingTracer initialization."""

    async def test_init_with_defaults(self, polygon_client: PolygonClient) -> None:
        """Test initialization with default parameters."""
        tracer = FundingTracer(polygon_client)

        assert tracer.polygon_client is polygon_client
        assert tracer.max_hops == 3
        assert await _queried_tokens() == [USDC_BRIDGED.lower(), USDC_NATIVE.lower()]

    def test_init_with_custom_max_hops(self, polygon_client: PolygonClient) -> None:
        """Test initialization with custom max_hops."""
        tracer = FundingTracer(polygon_client, max_hops=5)
        assert tracer.max_hops == 5

    async def test_init_with_custom_usdc_addresses(self) -> None:
        """Test initialization with custom USDC addresses."""
        custom = "0x1111111111111111111111111111111111111111"
        assert await _queried_tokens(usdc_addresses=[custom.upper()]) == [custom]

    def test_init_with_custom_entity_registry(self, polygon_client: PolygonClient) -> None:
        """Test initialization with custom entity registry."""
        registry = EntityRegistry()
        tracer = FundingTracer(polygon_client, entity_registry=registry)
        assert tracer.entity_registry is registry

    def test_init_creates_default_entity_registry(self, polygon_client: PolygonClient) -> None:
        """Test initialization creates default EntityRegistry if None."""
        tracer = FundingTracer(polygon_client, entity_registry=None)
        assert isinstance(tracer.entity_registry, EntityRegistry)


class TestFundingTracerTrace:
    """Tests for the trace method."""

    async def test_trace_terminates_at_known_cex(self, funding_tracer: FundingTracer) -> None:
        """Test trace terminates when starting at a CEX address."""
        result = await funding_tracer.trace(BINANCE_HOT_WALLET)

        assert result.target_address == BINANCE_HOT_WALLET.lower()
        assert result.origin_address == BINANCE_HOT_WALLET.lower()
        assert result.origin_type == EntityType.CEX_BINANCE.value
        assert result.hop_count == 0
        assert len(result.chain) == 0

    async def test_trace_no_transfers_found(self, funding_tracer: FundingTracer) -> None:
        """Test trace when no USDC transfers are found."""
        result = await funding_tracer.trace(TEST_WALLET)

        assert result.target_address == TEST_WALLET.lower()
        assert result.origin_address == TEST_WALLET.lower()
        assert result.chain == []
        assert result.origin_type == "unknown"
        assert result.hop_count == 0
        assert result.scan_incomplete is False

    async def test_trace_chunk_failure_does_not_adopt_a_later_funder(self) -> None:
        logs = TransferLogIndex()
        start = CHAIN_HEAD - DEFAULT_MAX_LOOKBACK_BLOCKS
        logs.fail_chunk(start, RuntimeError("rpc down"))
        logs.add_transfer(
            USDC_BRIDGED,
            transfer_to(
                TEST_WALLET,
                TEST_SOURCE,
                block_number=start + DEFAULT_CHUNK_SIZE_BLOCKS + 10,
                seed=1,
            ),
        )
        tracer = _tracer(logs)

        result = await tracer.trace(TEST_WALLET)

        assert result.scan_incomplete is True
        assert result.chain == []
        assert result.origin_type == "incomplete"
        assert await tracer.get_first_usdc_transfer(TEST_WALLET) is None

    async def test_trace_keeps_proven_hop_when_the_next_scan_fails(self) -> None:
        intermediate = "0x" + "22" * 20
        start = CHAIN_HEAD - DEFAULT_MAX_LOOKBACK_BLOCKS
        logs = TransferLogIndex()
        logs.add_transfer(
            USDC_BRIDGED,
            transfer_to(TEST_WALLET, intermediate, block_number=start + 10, seed=1),
        )
        logs.fail_chunk(start + DEFAULT_CHUNK_SIZE_BLOCKS, RuntimeError("later chunk"))
        tracer = _tracer(logs)

        result = await tracer.trace(TEST_WALLET)

        assert result.scan_incomplete is True
        assert result.origin_type == "incomplete"
        assert result.hop_count == 1
        assert result.chain[0].from_address == intermediate.lower()

    async def test_trace_reads_logs_from_the_logs_client(self) -> None:
        primary_logs = TransferLogIndex()
        funding_logs = TransferLogIndex()
        funding_logs.add_transfer(USDC_BRIDGED, transfer_to(TEST_WALLET, TEST_SOURCE, seed=7))
        primary = polygon_client_on(FakeEth(block_number=CHAIN_HEAD, logs=primary_logs))
        logs_client = polygon_client_on(FakeEth(block_number=CHAIN_HEAD, logs=funding_logs))
        tracer = FundingTracer(primary, logs_client=logs_client)

        result = await tracer.trace(TEST_WALLET)

        assert result.scan_incomplete is False
        assert result.hop_count == 1
        assert result.chain[0].from_address == TEST_SOURCE.lower()
        assert primary_logs.queries == []
        assert funding_logs.queries

    async def test_trace_finds_cex_origin(self, entity_registry: EntityRegistry) -> None:
        """Test trace finds CEX as funding origin."""
        logs = TransferLogIndex()
        logs.add_transfer(USDC_BRIDGED, transfer_to(TEST_WALLET, BINANCE_HOT_WALLET, seed=0xAB))
        tracer = FundingTracer(
            polygon_client_on(FakeEth(logs=logs)), entity_registry=entity_registry
        )

        result = await tracer.trace(TEST_WALLET)

        assert result.target_address == TEST_WALLET.lower()
        assert result.origin_address == BINANCE_HOT_WALLET.lower()
        assert result.origin_type == EntityType.CEX_BINANCE.value
        assert result.hop_count == 1
        assert result.is_cex_origin is True

    async def test_trace_multiple_hops(self, entity_registry: EntityRegistry) -> None:
        """Test trace follows multiple hops."""
        intermediate_wallet = "0x" + "11" * 20
        logs = TransferLogIndex()
        logs.add_transfer(USDC_BRIDGED, transfer_to(TEST_WALLET, intermediate_wallet, seed=1))
        logs.add_transfer(
            USDC_BRIDGED, transfer_to(intermediate_wallet, BINANCE_HOT_WALLET, seed=2)
        )
        tracer = FundingTracer(
            polygon_client_on(FakeEth(logs=logs)), entity_registry=entity_registry
        )

        result = await tracer.trace(TEST_WALLET)

        assert result.hop_count == 2
        assert result.origin_address == BINANCE_HOT_WALLET.lower()
        assert result.is_cex_origin is True

    async def test_trace_respects_max_hops(self, entity_registry: EntityRegistry) -> None:
        """Test trace stops at max_hops."""
        wallets = [f"0x{i:040x}" for i in range(10)]
        logs = TransferLogIndex()
        for i in range(len(wallets) - 1):
            logs.add_transfer(
                USDC_BRIDGED,
                transfer_to(wallets[i], wallets[i + 1], block_number=CHAIN_HEAD - i, seed=i),
            )
        tracer = FundingTracer(
            polygon_client_on(FakeEth(logs=logs)), entity_registry=entity_registry
        )

        result = await tracer.trace(wallets[0], max_hops=3)

        assert result.hop_count == 3
        assert result.origin_type == "unknown"

    async def test_trace_override_max_hops(self) -> None:
        """Test trace can override default max_hops."""
        tracer = _tracer_for_path([TEST_WALLET, TEST_SOURCE, BINANCE_HOT_WALLET])
        result = await tracer.trace(TEST_WALLET, max_hops=1)

        assert result.hop_count == 1
        assert result.origin_address == TEST_SOURCE
        assert result.origin_type == "unknown"
        assert (await tracer.trace(TEST_WALLET)).is_cex_origin is True


class TestGetFirstUsdcTransfer:
    """Tests for get_first_usdc_transfer method."""

    async def test_get_first_usdc_transfer_bridged(self, entity_registry: EntityRegistry) -> None:
        """Test getting first USDC transfer from bridged contract."""
        logs = TransferLogIndex()
        logs.add_transfer(USDC_BRIDGED, transfer_to(TEST_WALLET, TEST_SOURCE, seed=0xCC))
        tracer = FundingTracer(
            polygon_client_on(FakeEth(logs=logs)), entity_registry=entity_registry
        )

        result = await tracer.get_first_usdc_transfer(TEST_WALLET)

        assert result is not None
        assert result.from_address == TEST_SOURCE.lower()
        assert result.to_address == TEST_WALLET.lower()
        assert result.amount == Decimal(1_000_000)
        assert result.token == "USDC"

    async def test_get_first_usdc_transfer_native(self, entity_registry: EntityRegistry) -> None:
        """Test fallback to native USDC contract when the bridged contract has no transfer."""
        logs = TransferLogIndex()
        logs.add_transfer(USDC_NATIVE, transfer_to(TEST_WALLET, TEST_SOURCE, seed=0xDD))
        tracer = FundingTracer(
            polygon_client_on(FakeEth(logs=logs)), entity_registry=entity_registry
        )

        result = await tracer.get_first_usdc_transfer(TEST_WALLET)

        assert result is not None
        assert result.token == "USDC"
        assert [query.address.lower() for query in logs.queries][0] == USDC_BRIDGED.lower()
        assert USDC_NATIVE.lower() in {query.address.lower() for query in logs.queries}

    async def test_get_first_usdc_transfer_none_found(self, funding_tracer: FundingTracer) -> None:
        """Test returns None when no USDC transfers found."""
        result = await funding_tracer.get_first_usdc_transfer(TEST_WALLET)
        assert result is None


class TestFirstTokenTransferFailure:
    """A failed log scan is an incomplete hop, not a proven miss."""

    async def test_unreachable_chain_yields_no_first_transfer(self) -> None:
        tracer = _polygon_tracer(FakeEth(always_fail=True))

        assert await tracer.get_first_usdc_transfer(TEST_WALLET) is None
        result = await tracer.trace(TEST_WALLET)

        assert result.scan_incomplete is True
        assert result.chain == []
        assert result.origin_type == "incomplete"


class TestGetTransferLogs:
    """Tests for the transfer-log scan the tracer delegates to."""

    async def test_get_transfer_logs_formats_topics_correctly(self) -> None:
        """Test that transfer logs query is formatted correctly."""
        logs = TransferLogIndex()
        scanner = _scanner(logs)

        await scanner.get_transfer_logs(
            to_address=TEST_WALLET,
            token_address=USDC_BRIDGED,
            from_block=1,
            to_block=8_000,
        )

        assert len(logs.queries) == 1
        call_args = logs.queries[0]
        assert len(call_args.topics) == 3
        assert call_args.topics[0] == "0x" + TRANSFER_EVENT_SIGNATURE.hex().removeprefix("0x")
        assert call_args.required_topic(0).startswith("0x")
        assert call_args.topics[1] is None
        assert call_args.required_topic(2).endswith(TEST_WALLET.lower().replace("0x", ""))
        assert call_args.from_block == 1
        assert call_args.to_block == 8_000

    async def test_get_transfer_logs_respects_limit(self) -> None:
        """Test that limit parameter works correctly."""
        logs = TransferLogIndex()
        for i in range(10):
            logs.add_transfer(
                USDC_BRIDGED, transfer_to(TEST_WALLET, TEST_SOURCE, block_number=100 + i, seed=i)
            )
        scanner = _scanner(logs)

        result = await scanner.get_transfer_logs(
            to_address=TEST_WALLET,
            token_address=USDC_BRIDGED,
            limit=3,
            from_block=1,
            to_block=8_000,
        )

        assert len(result) == 3

    async def test_get_transfer_logs_chunks_large_ranges(self) -> None:
        """Ranges wider than chunk_size are split into multiple eth_getLogs calls."""
        logs = TransferLogIndex()
        scanner = _scanner(logs)

        await scanner.get_transfer_logs(
            to_address=TEST_WALLET,
            token_address=USDC_BRIDGED,
            from_block=1_000_000,
            to_block=1_025_000,
        )

        windows = [(query.from_block, query.to_block) for query in logs.queries]
        assert windows == [
            (1_000_000, 1_008_999),
            (1_009_000, 1_017_999),
            (1_018_000, 1_025_000),
        ]
        for from_block, to_block in windows:
            assert to_block - from_block + 1 <= 9_000

    async def test_get_transfer_logs_stops_when_limit_hit_mid_walk(self) -> None:
        """Walking should stop as soon as limit matches are gathered."""
        logs = TransferLogIndex()
        for i in range(5):
            logs.add_transfer(
                USDC_BRIDGED,
                transfer_to(TEST_WALLET, TEST_SOURCE, block_number=1_000_100 + i, seed=i),
            )
        scanner = _scanner(logs)

        result = await scanner.get_transfer_logs(
            to_address=TEST_WALLET,
            token_address=USDC_BRIDGED,
            limit=2,
            from_block=1_000_000,
            to_block=1_027_000,
        )

        assert len(result) == 2
        assert len(logs.queries) == 1

    async def test_get_transfer_logs_skips_failing_chunk(self) -> None:
        """A flaky chunk must not abort the whole trace; the walk moves on."""
        logs = TransferLogIndex()
        logs.fail_chunk(1_000_000, RuntimeError("RPC hiccup"))
        good_log = transfer_to(TEST_WALLET, TEST_SOURCE, block_number=1_009_500, seed=0xAA)
        logs.add_transfer(USDC_BRIDGED, good_log)
        scanner = _scanner(logs)

        result = await scanner.get_transfer_logs(
            to_address=TEST_WALLET,
            token_address=USDC_BRIDGED,
            from_block=1_000_000,
            to_block=1_018_000,
        )

        assert result == [good_log]
        assert len(logs.queries) == 3
        outcome = await scanner.scan_transfer_logs(
            to_address=TEST_WALLET,
            token_address=USDC_BRIDGED,
            from_block=1_000_000,
            to_block=1_018_000,
        )
        assert outcome.incomplete is True
        assert outcome.logs == [good_log]

    async def test_get_transfer_logs_resolves_latest_via_block_number(self) -> None:
        """to_block='latest' resolves via eth.block_number and from_block=0 is clamped."""
        logs = TransferLogIndex()
        scanner = _scanner(logs, block_number=5_000)

        await scanner.get_transfer_logs(to_address=TEST_WALLET, token_address=USDC_BRIDGED)

        assert [(query.from_block, query.to_block) for query in logs.queries] == [(0, 5_000)]

    async def test_get_transfer_logs_breaks_on_pruned_history(self) -> None:
        """A pruned-history error must short-circuit the whole walk."""
        logs = TransferLogIndex()
        good_log = transfer_to(TEST_WALLET, TEST_SOURCE, block_number=1_000_500, seed=0xAA)
        logs.add_transfer(USDC_BRIDGED, good_log)
        logs.fail_chunk(1_009_000, PRUNED_HISTORY_ERROR)
        logs.add_transfer(
            USDC_BRIDGED, transfer_to(TEST_WALLET, TEST_SOURCE, block_number=1_018_500, seed=0xBB)
        )
        scanner = _scanner(logs)

        result = await scanner.get_transfer_logs(
            to_address=TEST_WALLET,
            token_address=USDC_BRIDGED,
            from_block=1_000_000,
            to_block=1_027_000,
        )

        assert result == [good_log]
        assert len(logs.queries) == 2

    async def test_get_transfer_logs_default_lookback_fits_pruned_horizon(self) -> None:
        """Default max_lookback_blocks must stay inside what public RPCs serve."""
        assert DEFAULT_MAX_LOOKBACK_BLOCKS <= 100_000

    async def test_get_transfer_logs_topic_is_0x_prefixed(self) -> None:
        """The Transfer event topic passed to eth_getLogs must begin with 0x."""
        logs = TransferLogIndex()
        scanner = _scanner(logs)

        await scanner.get_transfer_logs(
            to_address=TEST_WALLET,
            token_address=USDC_BRIDGED,
            from_block=1,
            to_block=8_000,
        )

        query = logs.queries[0]
        assert query.required_topic(0).startswith("0x")
        assert len(query.required_topic(0)) == 2 + 64
        assert query.required_topic(2).startswith("0x")


class TestLogToFundingTransfer:
    """Tests for the FundingTransfer built from the first matching log."""

    async def test_log_to_funding_transfer_parses_correctly(self) -> None:
        """Test correct parsing of log to FundingTransfer."""
        logs = TransferLogIndex()
        logs.add_transfer(USDC_BRIDGED, transfer_to(TEST_WALLET, TEST_SOURCE, seed=0xEE))

        result = await _tracer(logs).get_first_usdc_transfer(TEST_WALLET)

        assert result == FundingTransfer(
            from_address=TEST_SOURCE.lower(),
            to_address=TEST_WALLET.lower(),
            amount=Decimal(1_000_000),
            token="USDC",
            tx_hash=f"{0xEE:064x}",
            block_number=CHAIN_HEAD,
            timestamp=datetime.fromtimestamp(1704369600, tz=UTC),
        )

    async def test_log_to_funding_transfer_handles_block_error(self) -> None:
        """Test graceful handling when block fetch fails."""
        logs = TransferLogIndex()
        logs.add_transfer(USDC_BRIDGED, transfer_to(TEST_WALLET, TEST_SOURCE, seed=0xFF))
        eth = FakeEth(block_number=CHAIN_HEAD, logs=logs, block_lookup_fails=True)

        result = await _polygon_tracer(eth).get_first_usdc_transfer(TEST_WALLET)

        assert result is not None
        assert result.from_address == TEST_SOURCE.lower()
        assert abs((datetime.now(UTC) - result.timestamp).total_seconds()) < 60


class TestGetFundingChainsBatch:
    """Tests for get_funding_chains_batch method."""

    @pytest.mark.asyncio
    async def test_batch_traces_multiple_addresses(
        self,
    ) -> None:
        """Test batch tracing multiple addresses."""
        tracer = _tracer_for_path([TEST_WALLET, TEST_SOURCE, BINANCE_HOT_WALLET])
        results = await tracer.get_funding_chains_batch([TEST_WALLET, TEST_SOURCE])

        assert set(results) == {TEST_WALLET, TEST_SOURCE}
        assert results[TEST_WALLET].hop_count == 2
        assert results[TEST_SOURCE].hop_count == 1
        assert results[TEST_WALLET].origin_address == BINANCE_HOT_WALLET
        assert results[TEST_SOURCE].origin_address == BINANCE_HOT_WALLET

    @pytest.mark.asyncio
    async def test_batch_handles_exceptions(
        self,
    ) -> None:
        """Test batch handles exceptions gracefully."""
        logs = _path_logs([TEST_SOURCE, BINANCE_HOT_WALLET])
        tracer = _TraceFailingTracer(
            polygon_client_on(FakeEth(block_number=CHAIN_HEAD, logs=logs)), TEST_WALLET
        )

        results = await tracer.get_funding_chains_batch([TEST_SOURCE, TEST_WALLET])

        assert len(results) == 2
        assert results[TEST_WALLET].origin_type == "error"
        assert results[TEST_SOURCE].origin_type == "cex_binance"
        assert results[TEST_SOURCE].hop_count == 1

    @pytest.mark.asyncio
    async def test_batch_empty_list(
        self,
        funding_tracer: FundingTracer,
    ) -> None:
        """Test batch with empty address list."""
        results = await funding_tracer.get_funding_chains_batch([])
        assert results == {}

    @pytest.mark.asyncio
    async def test_batch_respects_max_hops_override(
        self,
    ) -> None:
        """The batch override reaches a known origin beyond the default hop budget."""
        wallets = [TEST_WALLET, TEST_SOURCE, "0x" + "11" * 20, "0x" + "22" * 20]
        tracer = _tracer_for_path([*wallets, BINANCE_HOT_WALLET])

        ordinary = await tracer.get_funding_chains_batch([TEST_WALLET])
        extended = await tracer.get_funding_chains_batch([TEST_WALLET], max_hops=5)

        assert ordinary[TEST_WALLET].hop_count == 3
        assert ordinary[TEST_WALLET].origin_type == "unknown"
        assert extended[TEST_WALLET].hop_count == 4
        assert extended[TEST_WALLET].origin_address == BINANCE_HOT_WALLET
        assert extended[TEST_WALLET].is_cex_origin is True


class TestGetSuspiciousnessScore:
    """Tests for get_suspiciousness_score method."""

    def test_cex_origin_low_score(self, funding_tracer: FundingTracer) -> None:
        """Test CEX origin results in low suspiciousness."""
        chain = FundingChain(
            target_address=TEST_WALLET,
            origin_type="cex_binance",
            hop_count=1,
        )

        score = funding_tracer.get_suspiciousness_score(chain)

        assert score == 0.1

    def test_bridge_origin_low_score(self, funding_tracer: FundingTracer) -> None:
        """Test bridge origin results in low-medium suspiciousness."""
        chain = FundingChain(
            target_address=TEST_WALLET,
            origin_type="bridge_polygon",
            hop_count=1,
        )

        score = funding_tracer.get_suspiciousness_score(chain)

        assert score == 0.3

    def test_incomplete_scan_is_not_scored_as_a_proven_miss(
        self, funding_tracer: FundingTracer
    ) -> None:
        chain = FundingChain(
            target_address=TEST_WALLET,
            origin_type="incomplete",
            hop_count=0,
            scan_incomplete=True,
        )

        assert funding_tracer.get_suspiciousness_score(chain) == 0.5

    def test_unknown_no_transfers_high_score(self, funding_tracer: FundingTracer) -> None:
        """Test unknown origin with no transfers is most suspicious."""
        chain = FundingChain(
            target_address=TEST_WALLET,
            origin_type="unknown",
            hop_count=0,
        )

        score = funding_tracer.get_suspiciousness_score(chain)

        assert score == 1.0

    def test_unknown_max_hops_high_score(self, funding_tracer: FundingTracer) -> None:
        """Test unknown origin at max hops is suspicious."""
        chain = FundingChain(
            target_address=TEST_WALLET,
            origin_type="unknown",
            hop_count=3,  # Same as max_hops
        )

        score = funding_tracer.get_suspiciousness_score(chain)

        assert score == 0.7

    def test_unknown_partial_hops_medium_score(self, funding_tracer: FundingTracer) -> None:
        """Test unknown origin with partial hops is moderately suspicious."""
        chain = FundingChain(
            target_address=TEST_WALLET,
            origin_type="unknown",
            hop_count=1,
        )

        score = funding_tracer.get_suspiciousness_score(chain)

        assert 0.5 < score < 0.8


class TestFundingTransferModel:
    """Tests for FundingTransfer dataclass."""

    def test_amount_formatted_usdc(self) -> None:
        """Test formatted amount for USDC (6 decimals)."""
        transfer = FundingTransfer(
            from_address=TEST_SOURCE,
            to_address=TEST_WALLET,
            amount=Decimal("1500000"),  # 1.5 USDC
            token="USDC",
            tx_hash="0x" + "aa" * 32,
            block_number=50000000,
            timestamp=datetime.now(UTC),
        )

        assert transfer.amount_formatted == Decimal("1.5")

    def test_amount_formatted_other(self) -> None:
        """Test formatted amount for other tokens (18 decimals)."""
        transfer = FundingTransfer(
            from_address=TEST_SOURCE,
            to_address=TEST_WALLET,
            amount=Decimal("1500000000000000000"),  # 1.5 MATIC
            token="MATIC",
            tx_hash="0x" + "aa" * 32,
            block_number=50000000,
            timestamp=datetime.now(UTC),
        )

        assert transfer.amount_formatted == Decimal("1.5")


class TestFundingChainModel:
    """Tests for FundingChain dataclass."""

    def test_is_cex_origin(self) -> None:
        """Test is_cex_origin property."""
        chain = FundingChain(
            target_address=TEST_WALLET,
            origin_type="cex_binance",
        )
        assert chain.is_cex_origin is True

        chain2 = FundingChain(
            target_address=TEST_WALLET,
            origin_type="bridge_polygon",
        )
        assert chain2.is_cex_origin is False

    def test_is_bridge_origin(self) -> None:
        """Test is_bridge_origin property."""
        chain = FundingChain(
            target_address=TEST_WALLET,
            origin_type="bridge_polygon",
        )
        assert chain.is_bridge_origin is True

        chain2 = FundingChain(
            target_address=TEST_WALLET,
            origin_type="cex_coinbase",
        )
        assert chain2.is_bridge_origin is False

    def test_is_unknown_origin(self) -> None:
        """Test is_unknown_origin property."""
        chain = FundingChain(
            target_address=TEST_WALLET,
            origin_type="unknown",
        )
        assert chain.is_unknown_origin is True

    def test_total_amount_empty_chain(self) -> None:
        """Test total_amount with empty chain."""
        chain = FundingChain(target_address=TEST_WALLET)
        assert chain.total_amount == Decimal("0")

    def test_total_amount_with_transfers(self) -> None:
        """Test total_amount returns first transfer amount."""
        transfer = FundingTransfer(
            from_address=TEST_SOURCE,
            to_address=TEST_WALLET,
            amount=Decimal("5000000"),
            token="USDC",
            tx_hash="0x" + "aa" * 32,
            block_number=50000000,
            timestamp=datetime.now(UTC),
        )
        chain = FundingChain(
            target_address=TEST_WALLET,
            chain=[transfer],
        )

        assert chain.total_amount == Decimal("5000000")

    def test_funding_depth(self) -> None:
        """Test funding_depth property."""
        chain = FundingChain(
            target_address=TEST_WALLET,
            hop_count=3,
        )
        assert chain.funding_depth == 3

    def test_traced_at_defaults_to_an_aware_utc_timestamp(self) -> None:
        """A trace records when it ran, in UTC, so chains remain comparable across hosts."""
        before = datetime.now(UTC)
        chain = FundingChain(target_address=TEST_WALLET)
        after = datetime.now(UTC)

        assert chain.traced_at.tzinfo is UTC
        assert before <= chain.traced_at <= after


class TestConstants:
    """Tests for module constants."""

    def test_usdc_bridged_address(self) -> None:
        """Test USDC bridged contract address."""
        assert USDC_BRIDGED == "0x2791Bca1f2de4661ED88A30C99A7a9449Aa84174"

    def test_usdc_native_address(self) -> None:
        """Test USDC native contract address."""
        assert USDC_NATIVE == "0x3c499c542cEF5E3811e1192ce70d8cC03d5c3359"

    def test_transfer_event_signature(self) -> None:
        """Test Transfer event signature is correct keccak hash."""
        assert TRANSFER_EVENT_SIGNATURE is not None
        assert len(TRANSFER_EVENT_SIGNATURE) == 32
