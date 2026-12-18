"""Classify first-funding tx route for Core funding_route (CV-021 / T050)."""

from __future__ import annotations

from typing import Any

__all__ = ["classify_funding_route"]

_ROUTE_DIRECT = "direct"
_ROUTE_ROUTER = "router_or_deposit"


def classify_funding_route(
    *,
    proxy_wallet: str | None,
    first_funded_tx_hash: str | None,
    tx: dict[str, Any] | None,
) -> str | None:
    """Return route label when hash + tx decode succeed; else None (not produced)."""
    if not _usable_tx_hash(first_funded_tx_hash) or tx is None:
        return None
    to_addr = _as_addr(tx.get("to"))
    proxy = _as_addr(proxy_wallet)
    if to_addr is None or proxy is None:
        return None
    return _ROUTE_DIRECT if to_addr == proxy else _ROUTE_ROUTER


def _usable_tx_hash(raw: object) -> bool:
    if not isinstance(raw, str) or not raw.startswith("0x"):
        return False
    return len(raw) >= 10


def _as_addr(raw: object) -> str | None:
    if not isinstance(raw, str) or not raw.startswith("0x"):
        return None
    return raw.lower()
