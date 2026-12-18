"""Wallet-in-market Core producers (§5)."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from typing import Any

from polymarket_insider_tracker.ingestor.archive.core_bias import (
    EXPLAINED_INVENTORY_FLAT,
    FIELD_OK,
    core_status_from_fields,
)
from polymarket_insider_tracker.ingestor.archive.core_order import sorted_by_tape_order
from polymarket_insider_tracker.ingestor.archive.core_producers import ProducerResult

__all__ = [
    "WalletInMarketFill",
    "WalletInMarketInputs",
    "produce_wallet_in_market_core",
]


@dataclass(frozen=True)
class WalletInMarketFill:
    trade_ts: datetime
    observation_id: str
    proxy_wallet: str
    side: str
    token_id: str
    price: Decimal
    size_shares: Decimal
    block_number: int | None = None
    log_index: int | None = None
    notional_usdc: Decimal = Decimal(0)
    fill_fingerprint: str = ""


@dataclass(frozen=True)
class WalletInMarketInputs:
    subject_wallet: str
    subject_token_id: str
    subject_side: str
    subject_observation_id: str
    wallet_fills: Sequence[WalletInMarketFill]
    side_first_entries: Sequence[WalletInMarketFill]


def produce_wallet_in_market_core(inputs: WalletInMarketInputs) -> ProducerResult:
    """Materialize §5 Core fields from admitted-tape wallet/side history."""
    fills = sorted_by_tape_order(list(inputs.wallet_fills))
    avg_entry = _avg_entry_price(fills)
    values: dict[str, Any] = {
        "fills_in_market_so_far": len(fills),
        "avg_entry_price": avg_entry,
        "wallet_entry_rank": _wallet_entry_rank(inputs),
    }
    field_status = {
        "fills_in_market_so_far": FIELD_OK,
        "avg_entry_price": _avg_entry_status(avg_entry),
        "wallet_entry_rank": FIELD_OK,
    }
    status = core_status_from_fields(field_status)
    return ProducerResult(status=status, values=values, field_status=field_status)


def _avg_entry_status(value: object) -> str:
    return FIELD_OK if value is not None else EXPLAINED_INVENTORY_FLAT


def _avg_entry_price(fills: Sequence[WalletInMarketFill]) -> Decimal | None:
    inventory = Decimal(0)
    avg = Decimal(0)
    for fill in fills:
        inventory, avg = _apply_fill(inventory, avg, fill)
    if inventory <= 0:
        return None
    return avg.quantize(Decimal("0.000001"))


def _apply_fill(
    inventory: Decimal, avg: Decimal, fill: WalletInMarketFill
) -> tuple[Decimal, Decimal]:
    side = fill.side.upper()
    if side == "BUY":
        return _apply_buy(inventory, avg, fill.size_shares, fill.price)
    if side == "SELL":
        return _apply_sell(inventory, avg, fill.size_shares)
    return inventory, avg


def _apply_buy(
    inventory: Decimal, avg: Decimal, size: Decimal, price: Decimal
) -> tuple[Decimal, Decimal]:
    if size <= 0:
        return inventory, avg
    if inventory <= 0:
        return size, price
    new_inv = inventory + size
    new_avg = ((inventory * avg) + (size * price)) / new_inv
    return new_inv, new_avg


def _apply_sell(
    inventory: Decimal, avg: Decimal, size: Decimal
) -> tuple[Decimal, Decimal]:
    remaining = max(Decimal(0), inventory - size)
    if remaining <= 0:
        return Decimal(0), Decimal(0)
    return remaining, avg


def _wallet_entry_rank(inputs: WalletInMarketInputs) -> int | None:
    entries = sorted_by_tape_order(list(inputs.side_first_entries))
    for rank, entry in enumerate(entries, start=1):
        if entry.proxy_wallet == inputs.subject_wallet:
            return rank
    return None
