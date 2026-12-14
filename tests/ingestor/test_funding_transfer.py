"""Transfer-log funding result mapping and genesis exactness."""

from __future__ import annotations

import asyncio
from decimal import Decimal
from typing import Any

from web3 import AsyncWeb3

from polymarket_insider_tracker.ingestor.archive.enrichment import BudgetLedger
from polymarket_insider_tracker.ingestor.archive.funding_transfer import (
    POLYMARKET_PROTOCOL_CONTRACTS,
    WRITER_SCHEMA,
    InboundTransfer,
    _attach_block_times,
    _timestamp_seconds,
    install_polygon_poa_middleware,
    transfers_to_funding_result,
)


def test_transfers_hit_lookback_not_exact() -> None:
    rows = [
        InboundTransfer("0xf1", Decimal("10"), 100, "0xa"),
        InboundTransfer("0xf2", Decimal("5"), 200, "0xb"),
    ]
    result = transfers_to_funding_result(rows, truncated=False)
    assert result.status == "hit"
    assert result.funding_source == "transfer_logs"
    assert result.first_funding_exact is False
    assert result.first_funder == "0xf1"
    assert result.last_funder == "0xf2"
    assert result.payload["first_funded_tx_hash"] == "0xa"
    assert result.payload["writer_schema"] == WRITER_SCHEMA
    assert result.payload["exactness_reason"] == "missing_wallet_created_at"
    assert result.payload["last_funded_block"] == 200


def test_empty_miss_vs_partial() -> None:
    miss = transfers_to_funding_result([], truncated=False)
    assert miss.status == "miss"
    assert miss.first_funding_exact is None
    partial = transfers_to_funding_result([], truncated=True)
    assert partial.status == "partial"
    assert partial.first_funding_exact is False
    assert partial.payload["exactness_reason"] == "truncated"


def test_genesis_backed_complete_walk_is_exact() -> None:
    rows = [InboundTransfer("0xf1", Decimal("10"), 500, "0xa")]
    result = transfers_to_funding_result(
        rows,
        truncated=False,
        pruned=False,
        genesis_bound="2026-12-01T00:00:00+00:00",
        creation_block=400,
        covered_from_block=400,
        creation_in_window=True,
        exactness_reason="genesis_candidate",
    )
    assert result.status == "hit"
    assert result.first_funding_exact is True
    assert result.payload["exactness_reason"] == "genesis_empty_prefix"
    assert result.payload["creation_in_window"] is True


def test_creation_outside_lookback_not_exact() -> None:
    rows = [InboundTransfer("0xf1", Decimal("10"), 500, "0xa")]
    result = transfers_to_funding_result(
        rows,
        truncated=False,
        genesis_bound="2020-01-01T00:00:00+00:00",
        creation_block=1,
        covered_from_block=1000,
        creation_in_window=False,
        exactness_reason="creation_outside_lookback",
    )
    assert result.first_funding_exact is False
    assert result.payload["exactness_reason"] == "creation_outside_lookback"


def test_pruned_history_not_exact() -> None:
    rows = [InboundTransfer("0xf1", Decimal("10"), 500, "0xa")]
    result = transfers_to_funding_result(
        rows,
        truncated=False,
        pruned=True,
        genesis_bound="2026-12-01T00:00:00+00:00",
        creation_block=400,
        covered_from_block=400,
        creation_in_window=True,
    )
    assert result.status == "partial"
    assert result.first_funding_exact is False
    assert result.payload["exactness_reason"] == "pruned_history"


def test_truncated_budget_not_exact() -> None:
    rows = [InboundTransfer("0xf1", Decimal("10"), 500, "0xa")]
    result = transfers_to_funding_result(
        rows,
        truncated=True,
        genesis_bound="2026-12-01T00:00:00+00:00",
        creation_block=400,
        creation_in_window=True,
    )
    assert result.first_funding_exact is False
    assert result.payload["exactness_reason"] == "truncated"


def test_polygon_poa_middleware_is_installed() -> None:
    w3 = AsyncWeb3(AsyncWeb3.AsyncHTTPProvider("http://127.0.0.1:9"))
    before = len(w3.middleware_onion.middleware)
    install_polygon_poa_middleware(w3)
    assert len(w3.middleware_onion.middleware) == before + 1


def test_timestamp_seconds_accepts_int_like_values() -> None:
    assert _timestamp_seconds({"timestamp": 1_700_000_000}) == 1_700_000_000
    assert _timestamp_seconds({"timestamp": "1700000000"}) == 1_700_000_000
    assert _timestamp_seconds({"timestamp": None}) is None
    assert _timestamp_seconds({"timestamp": True}) is None


def test_attach_block_times_writes_iso_clocks_from_get_block() -> None:
    asyncio.run(_assert_attach_writes_clocks())


async def _assert_attach_writes_clocks() -> None:
    scanner = _FakeTimestampScanner()
    ledger = BudgetLedger(wall_seconds=60, rpc_cap=8, hydrate_pages=10, hydrate_seconds=15)
    payload: dict[str, Any] = {"first_funded_block": 100, "last_funded_block": 200}
    await _attach_block_times(payload, scanner=scanner, ledger=ledger)  # type: ignore[arg-type]
    assert payload["first_funded_at"] == "2023-11-14T22:13:20+00:00"
    assert payload["last_deposit_at"] == "2023-11-14T22:30:00+00:00"
    assert ledger.rpc_used == 2


class _FakeEth:
    async def get_block(self, block_number: int) -> dict[str, int]:
        return {"timestamp": 1_700_000_000 + (block_number - 100) * 10}


class _FakeWeb3:
    def __init__(self) -> None:
        self.eth = _FakeEth()


class _FakeHost:
    def select_web3(self) -> _FakeWeb3:
        return _FakeWeb3()


class _FakeTimestampScanner:
    polygon_client = _FakeHost()


def test_funding_dim_blocks_reuse_partial_scan_incomplete() -> None:
    from polymarket_insider_tracker.ingestor.archive.funding_sync import (
        funding_dim_blocks_reuse,
        funding_payload_scan_incomplete,
    )
    from polymarket_insider_tracker.storage.models import ProxyFundingModel

    assert funding_payload_scan_incomplete({"truncated": True}) is True
    assert funding_payload_scan_incomplete({"pruned": True}) is True
    row = ProxyFundingModel(
        proxy_wallet="0x1",
        funding_lookup_status="partial",
        payload={"writer_schema": "transfer_logs_v2", "truncated": True},
    )
    assert funding_dim_blocks_reuse(row, can_upgrade=True) is True
    row.funding_lookup_status = "hit"
    assert funding_dim_blocks_reuse(row, can_upgrade=True) is False


def test_transfers_to_funding_result_strips_protocol_funders() -> None:
    protocol = next(iter(POLYMARKET_PROTOCOL_CONTRACTS))
    rows = [
        InboundTransfer(funder=protocol, amount_usdc=Decimal("1"), block_number=1, tx_hash="0xa"),
        InboundTransfer(
            funder="0x1184d0edb04ad37fa64fd1db0ef33c2819636db6",
            amount_usdc=Decimal("5"),
            block_number=2,
            tx_hash="0xb",
        ),
    ]
    result = transfers_to_funding_result(rows, truncated=False)
    assert result.status == "hit"
    assert result.first_funder == "0x1184d0edb04ad37fa64fd1db0ef33c2819636db6"
    assert result.payload["inbound_count"] == 1


def test_is_external_inbound_excludes_protocol_and_post_trade_blocks() -> None:
    from polymarket_insider_tracker.ingestor.archive.funding_transfer import (
        POLYMARKET_PROTOCOL_CONTRACTS,
        _is_external_inbound,
        funding_payload_has_protocol_funder,
    )

    protocol_addr = next(iter(POLYMARKET_PROTOCOL_CONTRACTS))
    protocol_tx = InboundTransfer(
        funder=protocol_addr,
        amount_usdc=Decimal("500"),
        block_number=100,
        tx_hash="0x1",
    )
    post_trade_tx = InboundTransfer(
        funder="0x1184d0edb04ad37fa64fd1db0ef33c2819636db6",
        amount_usdc=Decimal("500"),
        block_number=105,
        tx_hash="0x2",
    )
    external_tx = InboundTransfer(
        funder="0x1184d0edb04ad37fa64fd1db0ef33c2819636db6",
        amount_usdc=Decimal("500"),
        block_number=99,
        tx_hash="0x3",
    )
    assert _is_external_inbound(protocol_tx, max_block=100) is False
    assert _is_external_inbound(post_trade_tx, max_block=100) is False
    assert _is_external_inbound(external_tx, max_block=100) is True
    assert funding_payload_has_protocol_funder({"first_funder": protocol_addr}) is True
    assert funding_payload_has_protocol_funder({"last_funder": protocol_addr}) is True
    assert (
        funding_payload_has_protocol_funder(
            {"first_funder": "0x1184d0edb04ad37fa64fd1db0ef33c2819636db6"}
        )
        is False
    )
