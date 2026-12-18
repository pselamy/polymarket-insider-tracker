"""Wash-excluding Useful producers — persist early; analysis readiness stays gated_wash."""

from __future__ import annotations

from decimal import Decimal
from typing import Any

from polymarket_insider_tracker.ingestor.archive.core_producers import ProducerResult
from polymarket_insider_tracker.ingestor.archive.useful_readiness import useful_wash_ready

__all__ = ["produce_wash_useful"]


def produce_wash_useful(
    *,
    wash_exclusions_complete: bool,
    size_vs_volume_24h_ex_wash: Decimal | None = None,
    volume_24h_ex_wash: Decimal | None = None,
    market_wash_share_24h: float | None = None,
) -> ProducerResult:
    """Persist wash-ex diagnostics without claiming analysis-ready."""
    gate = useful_wash_ready(wash_exclusions_complete=wash_exclusions_complete)
    status_code = "ok" if gate.ready else "gated_wash"
    values: dict[str, Any] = {
        "size_vs_volume_24h_ex_wash": _as_float(size_vs_volume_24h_ex_wash),
        "volume_24h_ex_wash": _as_float(volume_24h_ex_wash),
        "market_wash_share_24h": market_wash_share_24h,
    }
    field_status = dict.fromkeys(values, status_code)
    return ProducerResult(status="gated", values=values, field_status=field_status)


def _as_float(value: Decimal | float | None) -> float | None:
    if value is None:
        return None
    return float(value)
