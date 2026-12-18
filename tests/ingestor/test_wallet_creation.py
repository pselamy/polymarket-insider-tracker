"""D-002: on-chain wallet_created_at binary search."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from polymarket_insider_tracker.config import ArchiveSettings
from polymarket_insider_tracker.ingestor.archive.enrichment import BudgetLedger
from polymarket_insider_tracker.ingestor.archive.wallet_creation import (
    resolve_wallet_created_at,
)

_PROXY = "0xabcdef0123456789abcdef0123456789abcdef01"


class _FakeScanner:
    def __init__(self, *, code_from: int, head: int = 1000, head_ts: int = 1_700_000_000) -> None:
        self.code_from = code_from
        self.head = head
        self.head_ts = head_ts
        self.calls = 0

    async def head_block(self) -> tuple[int, int] | None:
        self.calls += 1
        return self.head, self.head_ts

    async def has_code(self, _address: str, block_number: int) -> bool | None:
        self.calls += 1
        return block_number >= self.code_from

    async def block_timestamp(self, block_number: int) -> int | None:
        self.calls += 1
        return self.head_ts - (self.head - block_number) * 2


@pytest.mark.asyncio
async def test_resolve_wallet_created_at_binsearch() -> None:
    scanner = _FakeScanner(code_from=400)
    ledger = BudgetLedger.from_settings(
        ArchiveSettings(ARCHIVE_ENABLED=True, ARCHIVE_ENRICHMENT_RPC_CAP=64)
    )
    result = await resolve_wallet_created_at(
        scanner, proxy_wallet=_PROXY, ledger=ledger
    )
    assert result.creation_block == 400
    assert result.wallet_created_at == datetime.fromtimestamp(
        scanner.head_ts - (1000 - 400) * 2, tz=UTC
    )
    assert result.reason == "code_binsearch"
    assert scanner.calls <= 30


@pytest.mark.asyncio
async def test_resolve_rejects_invalid_address_without_rpc() -> None:
    scanner = _FakeScanner(code_from=1)
    ledger = BudgetLedger.from_settings(
        ArchiveSettings(ARCHIVE_ENABLED=True, ARCHIVE_ENRICHMENT_RPC_CAP=64)
    )
    result = await resolve_wallet_created_at(
        scanner, proxy_wallet="not-an-address", ledger=ledger
    )
    assert result.wallet_created_at is None
    assert result.reason == "invalid_address"
    assert scanner.calls == 0


@pytest.mark.asyncio
async def test_resolve_checksums_mixed_case_proxy() -> None:
    """Soak13: mixed-case proxy without EIP-55 checksum caused InvalidAddress."""
    mixed = "0xAbCdEf0123456789aBcDeF0123456789AbCdEf01"
    seen: list[str] = []

    class _Recording(_FakeScanner):
        async def has_code(self, address: str, block_number: int) -> bool | None:
            seen.append(address)
            return await super().has_code(address, block_number)

    scanner = _Recording(code_from=400)
    ledger = BudgetLedger.from_settings(
        ArchiveSettings(ARCHIVE_ENABLED=True, ARCHIVE_ENRICHMENT_RPC_CAP=64)
    )
    result = await resolve_wallet_created_at(
        scanner, proxy_wallet=mixed, ledger=ledger
    )
    from polymarket_insider_tracker.ingestor.archive.evm_ids import checksum_evm_address

    assert result.reason == "code_binsearch"
    assert seen
    expected = checksum_evm_address(mixed)
    assert expected is not None
    assert all(addr == expected for addr in seen)


@pytest.mark.asyncio
async def test_resolve_stops_when_rpc_budget_exhausted() -> None:
    scanner = _FakeScanner(code_from=1)
    ledger = BudgetLedger.from_settings(
        ArchiveSettings(ARCHIVE_ENABLED=True, ARCHIVE_ENRICHMENT_RPC_CAP=2)
    )
    result = await resolve_wallet_created_at(
        scanner, proxy_wallet=_PROXY, ledger=ledger
    )
    assert result.wallet_created_at is None
    assert result.reason in {
        "rpc_budget",
        "head_unresolved",
        "no_code_at_head",
        "binsearch_unresolved",
        "rpc_failed",
    }
