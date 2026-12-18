"""Sibling Useful payload merge and same-pass rematerialize shape."""

from __future__ import annotations

from polymarket_insider_tracker.ingestor.archive.trade_features import (
    merge_core_payload,
    merge_useful_payload,
)


def test_merge_useful_preserves_core_and_never_nests() -> None:
    base = merge_core_payload(
        {"strength": "strong"},
        core_values={"bet_outcome_prob": "0.4"},
        core_status="ok",
        field_status={"bet_outcome_prob": "ok"},
    )
    out = merge_useful_payload(
        base,
        useful_values={"hour_et": 14, "weekday": 2},
        useful_status="ready",
        field_status={"hour_et": "ok", "weekday": "ok"},
    )
    assert "core" in out
    assert out["core"]["fields"]["bet_outcome_prob"] == "0.4"
    assert "useful" in out
    assert out["useful"]["fields"]["hour_et"] == 14
    assert "useful" not in out["core"]
    assert "hour_et" not in out["core"]["fields"]


def test_merge_useful_alone_does_not_create_core() -> None:
    out = merge_useful_payload(
        None,
        useful_values={"off_hours": True},
        useful_status="partial",
        field_status={"off_hours": "ok"},
    )
    assert "core" not in out
    assert out["useful"]["fields"]["off_hours"] is True


def test_same_pass_rematerialize_shape() -> None:
    """fully_enriched path builds core then useful onto one payload dict."""
    tip = {"strength": "strong"}
    with_core = merge_core_payload(
        tip,
        core_values={"size_vs_volume_24h": "1.2"},
        core_status="ok",
        field_status={"size_vs_volume_24h": "ok"},
    )
    with_both = merge_useful_payload(
        with_core,
        useful_values={"trades_10m": 3},
        useful_status="partial",
        field_status={"trades_10m": "ok"},
    )
    assert with_both["core"]["fields"]["size_vs_volume_24h"] == "1.2"
    assert with_both["useful"]["fields"]["trades_10m"] == 3
