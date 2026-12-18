"""Useful producers explain nulls; no fake ready under arm miss."""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal

from polymarket_insider_tracker.ingestor.archive.useful_producers import (
    UsefulBuildInputs,
    build_useful_producer_result,
    useful_honesty_from_arm_status,
)


def test_skipped_budget_honesty_code() -> None:
    assert useful_honesty_from_arm_status("skipped_budget") == "skipped_budget"
    assert useful_honesty_from_arm_status("failed") == "failed"


def test_build_useful_explains_gated_and_missing() -> None:
    inputs = UsefulBuildInputs(
        trade_ts=datetime(2026, 12, 17, 12, 0, tzinfo=UTC),
        side="BUY",
        proxy_wallet="w1",
        notional_usdc=Decimal("100"),
        price=Decimal("0.5"),
        market_open_ts=None,
        receipt_status="failed",
        fills_in_tx=None,
        wallet_hydrate_status="partial",
        exact_external_funder=False,
        protocol_only_inbound=False,
        owner_address=None,
        signed_flow_kpi_published=False,
        wash_exclusions_complete=False,
        market_count_priors=(),
        tape_peer_priors=(),
        wallet_priors=(),
    )
    result = build_useful_producer_result(inputs)
    assert result.field_status["secs_since_market_open"] == "market_open_missing"
    assert result.field_status["insider_knowledge_phase"] == "lifecycle_bounds_missing"
    assert result.field_status["fills_in_tx"] == "receipt_incomplete"
    assert "gated_hydrate" in result.field_status["lifetime_is_first_trade"]
    assert result.field_status["kyle_lambda_1h"] == "gated_lambda"
    assert result.status in {"gated", "partial"}
