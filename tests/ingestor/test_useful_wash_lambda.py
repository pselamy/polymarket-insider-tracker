"""Wash-ex and λ Useful: persist early, gate readiness; never Core denom."""

from __future__ import annotations

from decimal import Decimal

from polymarket_insider_tracker.ingestor.archive.trade_features import (
    merge_core_payload,
    merge_useful_payload,
)
from polymarket_insider_tracker.ingestor.archive.useful_signed_flow import (
    produce_signed_flow_useful,
)
from polymarket_insider_tracker.ingestor.archive.useful_wash import produce_wash_useful


def test_wash_persist_early_gated() -> None:
    result = produce_wash_useful(
        wash_exclusions_complete=False,
        volume_24h_ex_wash=Decimal("500"),
        market_wash_share_24h=0.1,
    )
    assert result.values["volume_24h_ex_wash"] == 500.0
    assert result.field_status["volume_24h_ex_wash"] == "gated_wash"


def test_lambda_persist_early_gated() -> None:
    result = produce_signed_flow_useful(
        signed_flow_kpi_published=False,
        kyle_lambda_1h=0.02,
        buy_imbalance_1h=0.3,
        lambda_percentile=0.8,
        size_over_implied_depth=12.5,
    )
    assert result.values["kyle_lambda_1h"] == 0.02
    assert result.field_status["kyle_lambda_1h"] == "gated_lambda"
    assert result.values["lambda_percentile"] == 0.8
    assert result.values["size_over_implied_depth"] == 12.5
    assert result.field_status["lambda_percentile"] == "gated_lambda"
    assert result.field_status["size_over_implied_depth"] == "gated_lambda"


def test_wash_ex_never_in_core_payload() -> None:
    core = merge_core_payload(
        None,
        core_values={"size_vs_volume_24h": "1.0"},
        core_status="ok",
        field_status={"size_vs_volume_24h": "ok"},
    )
    wash = produce_wash_useful(
        wash_exclusions_complete=False,
        size_vs_volume_24h_ex_wash=Decimal("2.0"),
    )
    out = merge_useful_payload(
        core,
        useful_values=wash.values,
        useful_status=wash.status,
        field_status=wash.field_status,
    )
    assert "size_vs_volume_24h_ex_wash" not in out["core"]["fields"]
    assert out["useful"]["fields"]["size_vs_volume_24h_ex_wash"] == 2.0
