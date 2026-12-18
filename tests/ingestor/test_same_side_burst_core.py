"""§6 same-side / burst Core producers."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal

from polymarket_insider_tracker.ingestor.archive.core_bias import (
    EXPLAINED_BURST_NOT_FORMED,
    FIELD_OK,
)
from polymarket_insider_tracker.ingestor.archive.same_side_burst_core import (
    SameSideBurstInputs,
    SameSideFill,
    produce_same_side_burst_core,
)


def _fill(
    *,
    minutes: int,
    obs: str,
    wallet: str,
    notional: str = "100",
    fp: str | None = None,
) -> SameSideFill:
    ts = datetime(2026, 11, 30, 12, tzinfo=UTC) + timedelta(minutes=minutes)
    return SameSideFill(
        trade_ts=ts,
        observation_id=obs,
        proxy_wallet=wallet,
        notional_usdc=Decimal(notional),
        fill_fingerprint=fp or obs,
        block_number=minutes,
        log_index=0,
    )


def test_same_side_windows_exclude_subject() -> None:
    subject = _fill(minutes=0, obs="s", wallet="w3")
    prior = _fill(minutes=-10, obs="p", wallet="w1")
    result = produce_same_side_burst_core(
        SameSideBurstInputs(
            subject_wallet="w3",
            subject_observation_id="s",
            subject_trade_ts=subject.trade_ts,
            matching_side_fills=[prior, subject],
        )
    )
    assert result.values["same_side_wallets_30m"] == 1
    assert result.values["same_side_wallets_5m"] == 0
    assert result.field_status["same_side_wallets_30m"] == FIELD_OK


def test_burst_origin_with_three_wallets() -> None:
    a = _fill(minutes=0, obs="a", wallet="w1")
    b = _fill(minutes=10, obs="b", wallet="w2")
    c = _fill(minutes=20, obs="c", wallet="w3")
    result = produce_same_side_burst_core(
        SameSideBurstInputs(
            subject_wallet="w3",
            subject_observation_id="c",
            subject_trade_ts=c.trade_ts,
            matching_side_fills=[a, b, c],
        )
    )
    assert result.values["burst_id"] == "a"
    assert result.values["is_burst_originator"] is False
    assert result.values["secs_after_burst_start"] == 20 * 60
    assert result.values["burst_notional_2h"] == Decimal("300.000000")


def test_no_burst_with_two_wallets() -> None:
    a = _fill(minutes=0, obs="a", wallet="w1")
    b = _fill(minutes=10, obs="b", wallet="w2")
    result = produce_same_side_burst_core(
        SameSideBurstInputs(
            subject_wallet="w2",
            subject_observation_id="b",
            subject_trade_ts=b.trade_ts,
            matching_side_fills=[a, b],
        )
    )
    assert result.values["burst_id"] is None
    assert result.values["is_burst_originator"] is None
    assert result.field_status["burst_id"] == EXPLAINED_BURST_NOT_FORMED
    assert result.field_status["is_burst_originator"] == EXPLAINED_BURST_NOT_FORMED
    assert result.field_status["secs_after_burst_start"] == EXPLAINED_BURST_NOT_FORMED
