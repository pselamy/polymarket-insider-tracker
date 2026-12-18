"""On-chain wallet_created_at via contract-code binary search (D-002 / T049)."""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Protocol

from polymarket_insider_tracker.ingestor.archive.enrichment import BudgetLedger

__all__ = [
    "CreationResolveResult",
    "CodePresenceScanner",
    "resolve_wallet_created_at",
]

logger = logging.getLogger(__name__)

_MAX_BINSEARCH_STEPS = 24


class CodePresenceScanner(Protocol):
    async def head_block(self) -> tuple[int, int] | None:
        """Return (block_number, timestamp_seconds) or None."""

    async def has_code(self, address: str, block_number: int) -> bool | None:
        """True if contract code present at block; None on RPC failure."""

    async def block_timestamp(self, block_number: int) -> int | None:
        """Block timestamp seconds, or None."""


@dataclass(frozen=True)
class CreationResolveResult:
    wallet_created_at: datetime | None
    creation_block: int | None
    reason: str


async def resolve_wallet_created_at(
    scanner: CodePresenceScanner,
    *,
    proxy_wallet: str,
    ledger: BudgetLedger,
) -> CreationResolveResult:
    """Find first block where proxy has code; map to timestamp for genesis Transfer."""
    from polymarket_insider_tracker.ingestor.archive.evm_ids import checksum_evm_address

    address = checksum_evm_address(proxy_wallet)
    if address is None:
        return CreationResolveResult(None, None, "invalid_address")
    return await _resolve_checksummed(scanner, ledger, address)


async def _resolve_checksummed(
    scanner: CodePresenceScanner, ledger: BudgetLedger, address: str
) -> CreationResolveResult:
    head = await _spend_head(scanner, ledger)
    if head is None:
        return CreationResolveResult(None, None, "head_unresolved")
    head_number, _head_ts = head
    present_head = await _code_at(scanner, ledger, address, head_number)
    if present_head is not True:
        reason = "rpc_failed" if present_head is None else "no_code_at_head"
        return CreationResolveResult(None, None, reason)
    creation_block = await _binsearch_first_code(
        scanner, ledger, address, head_number=head_number
    )
    if creation_block is None:
        return CreationResolveResult(None, None, "binsearch_unresolved")
    return await _result_from_block(scanner, ledger, creation_block)


async def _binsearch_first_code(
    scanner: CodePresenceScanner,
    ledger: BudgetLedger,
    proxy_wallet: str,
    *,
    head_number: int,
) -> int | None:
    lo, hi, steps = 0, head_number, 0
    while lo < hi and steps < _MAX_BINSEARCH_STEPS:
        mid = (lo + hi) // 2
        lo, hi, failed = await _narrow_code_window(
            scanner, ledger, proxy_wallet, lo=lo, hi=hi, mid=mid
        )
        if failed:
            return None
        steps += 1
    return lo if lo <= head_number else None


async def _narrow_code_window(
    scanner: CodePresenceScanner,
    ledger: BudgetLedger,
    proxy_wallet: str,
    *,
    lo: int,
    hi: int,
    mid: int,
) -> tuple[int, int, bool]:
    present = await _code_at(scanner, ledger, proxy_wallet, mid)
    if present is None:
        return lo, hi, True
    if present:
        return lo, mid, False
    return mid + 1, hi, False


async def _result_from_block(
    scanner: CodePresenceScanner, ledger: BudgetLedger, block: int
) -> CreationResolveResult:
    ts = await _spend_block_ts(scanner, ledger, block)
    if ts is None:
        return CreationResolveResult(None, block, "timestamp_unresolved")
    created = datetime.fromtimestamp(ts, tz=UTC)
    return CreationResolveResult(created, block, "code_binsearch")


async def _spend_head(
    scanner: CodePresenceScanner, ledger: BudgetLedger
) -> tuple[int, int] | None:
    if not ledger.can_spend_rpc():
        return None
    ledger.spend_rpc(1)
    return await scanner.head_block()


async def _code_at(
    scanner: CodePresenceScanner, ledger: BudgetLedger, address: str, block: int
) -> bool | None:
    if not ledger.can_spend_rpc():
        return None
    ledger.spend_rpc(1)
    return await scanner.has_code(address, block)


async def _spend_block_ts(
    scanner: CodePresenceScanner, ledger: BudgetLedger, block: int
) -> int | None:
    if not ledger.can_spend_rpc():
        return None
    ledger.spend_rpc(1)
    return await scanner.block_timestamp(block)
