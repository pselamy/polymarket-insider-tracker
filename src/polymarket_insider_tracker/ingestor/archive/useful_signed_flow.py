"""λ / imbalance Useful producers — persist early; overweight gated on G-050 KPI."""

from __future__ import annotations

from typing import Any

from polymarket_insider_tracker.ingestor.archive.core_producers import ProducerResult
from polymarket_insider_tracker.ingestor.archive.useful_readiness import (
    useful_lambda_overweight_ready,
)

__all__ = ["produce_signed_flow_useful"]


def produce_signed_flow_useful(
    *,
    signed_flow_kpi_published: bool,
    kyle_lambda_1h: float | None = None,
    kyle_lambda_24h: float | None = None,
    lambda_percentile: float | None = None,
    size_over_implied_depth: float | None = None,
    buy_imbalance_1h: float | None = None,
) -> ProducerResult:
    """Write λ-family Useful values; overweight readiness stays gated without KPI."""
    gate = useful_lambda_overweight_ready(signed_flow_kpi_published=signed_flow_kpi_published)
    status_code = "ok" if gate.ready else "gated_lambda"
    values: dict[str, Any] = {
        "kyle_lambda_1h": kyle_lambda_1h,
        "kyle_lambda_24h": kyle_lambda_24h,
        "lambda_percentile": lambda_percentile,
        "size_over_implied_depth": size_over_implied_depth,
        "buy_imbalance_1h": buy_imbalance_1h,
    }
    field_status = dict.fromkeys(values, status_code)
    return ProducerResult(status="gated", values=values, field_status=field_status)
