"""Core snapshot payloads: order-as-of immutability and admitted-tape denominators."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any, cast

import pytest
from sqlalchemy import select

from polymarket_insider_tracker.config import ArchiveSettings
from polymarket_insider_tracker.ingestor.archive.core_bias import (
    BIAS_BUY_SIDE_EXPOSURE_PROXY,
    FIELD_OK,
)
from polymarket_insider_tracker.ingestor.archive.enrichment import ArmContext, BudgetLedger
from polymarket_insider_tracker.ingestor.archive.enrichment_arms import (
    apply_observation_fingerprint,
)
from polymarket_insider_tracker.ingestor.archive.single_trade_core import (
    SingleTradeCoreInputs,
    compare_core_fields,
    match_once_notionals,
    produce_single_trade_core,
)
from polymarket_insider_tracker.ingestor.archive.trade_features import merge_core_payload
from polymarket_insider_tracker.storage.models import TradeFeaturesModel
from tests.ingestor.featured_enrichment_harness import (
    market_row,
    memory_factory,
    stamp,
    trade_row,
)


def _as_payload_dict(payload: object) -> dict[str, Any]:
    assert isinstance(payload, dict)
    return cast(dict[str, Any], payload)


def test_single_trade_buy_sets_prob_payoff_max_profit() -> None:
    ts = datetime(2026, 11, 30, tzinfo=UTC)
    result = produce_single_trade_core(
        SingleTradeCoreInputs(
            price=Decimal("0.25"),
            size_shares=Decimal("100"),
            notional_usdc=Decimal("25"),
            exposure_increases=True,
            trade_ts=ts,
            end_date=ts + timedelta(hours=2),
            market_notionals_fp_once=[Decimal("10"), Decimal("20")],
            market_volume_fp_once=Decimal("30"),
        )
    )
    assert result.status == "ok"
    assert result.values["bet_outcome_prob"] == Decimal("0.25")
    assert result.values["payoff_multiple"] == Decimal("4.000000")
    assert result.values["max_profit_usdc"] == Decimal("75.000000")
    assert result.values["size_vs_market_median_24h"] == Decimal("1.666667")
    assert result.values["size_vs_volume_24h"] == Decimal("0.833333")
    assert result.values["secs_to_deadline"] == 7200.0


def test_single_trade_rejects_wash_cleaned_denominator() -> None:
    ts = datetime(2026, 11, 30, tzinfo=UTC)
    result = produce_single_trade_core(
        SingleTradeCoreInputs(
            price=Decimal("0.5"),
            size_shares=Decimal("10"),
            notional_usdc=Decimal("5"),
            exposure_increases=True,
            trade_ts=ts,
            end_date=None,
            market_notionals_fp_once=[Decimal("5")],
            market_volume_fp_once=Decimal("5"),
            wash_cleaned_denominator=True,
        )
    )
    assert result.status == "rejected_wash_denominator"
    assert result.values["size_vs_volume_24h"] is None


def test_single_trade_sell_nulls_prob_family() -> None:
    ts = datetime(2026, 11, 30, tzinfo=UTC)
    result = produce_single_trade_core(
        SingleTradeCoreInputs(
            price=Decimal("0.40"),
            size_shares=Decimal("50"),
            notional_usdc=Decimal("20"),
            exposure_increases=False,
            trade_ts=ts,
            end_date=ts + timedelta(hours=1),
            market_notionals_fp_once=[Decimal("10")],
            market_volume_fp_once=Decimal("10"),
        )
    )
    assert result.status == "ok"
    assert result.values["bet_outcome_prob"] is None
    assert result.values["payoff_multiple"] is None
    assert result.values["max_profit_usdc"] is None
    assert result.values["secs_to_deadline"] == 3600.0
    assert result.field_status["bet_outcome_prob"] == BIAS_BUY_SIDE_EXPOSURE_PROXY
    assert result.field_status["secs_to_deadline"] == FIELD_OK


def test_single_trade_price_zero_nulls_payoff() -> None:
    ts = datetime(2026, 11, 30, tzinfo=UTC)
    result = produce_single_trade_core(
        SingleTradeCoreInputs(
            price=Decimal("0"),
            size_shares=Decimal("10"),
            notional_usdc=Decimal("0"),
            exposure_increases=True,
            trade_ts=ts,
            end_date=None,
            market_notionals_fp_once=[],
            market_volume_fp_once=None,
        )
    )
    assert result.values["bet_outcome_prob"] == Decimal("0")
    assert result.values["payoff_multiple"] is None
    assert result.values["max_profit_usdc"] == Decimal("10.000000")
    assert result.values["size_vs_market_median_24h"] is None
    assert result.values["size_vs_volume_24h"] is None
    assert result.values["secs_to_deadline"] is None


def test_single_trade_price_one_zero_max_profit() -> None:
    ts = datetime(2026, 11, 30, tzinfo=UTC)
    result = produce_single_trade_core(
        SingleTradeCoreInputs(
            price=Decimal("1"),
            size_shares=Decimal("8"),
            notional_usdc=Decimal("8"),
            exposure_increases=True,
            trade_ts=ts,
            end_date=None,
            market_notionals_fp_once=[Decimal("8")],
            market_volume_fp_once=Decimal("8"),
        )
    )
    assert result.values["payoff_multiple"] == Decimal("1.000000")
    assert result.values["max_profit_usdc"] == Decimal("0.000000")


def test_compare_core_fields_string_normalizes() -> None:
    expected = {"bet_outcome_prob": Decimal("0.40"), "secs_to_deadline": 3600.0}
    observed = {"bet_outcome_prob": "0.40", "secs_to_deadline": "3600.0"}
    assert compare_core_fields(expected, observed) == []
    mismatched = {"bet_outcome_prob": "0.41", "secs_to_deadline": "3600.0"}
    assert compare_core_fields(expected, mismatched) == ["bet_outcome_prob"]


def test_single_trade_empty_window_and_shared_fp_denominator() -> None:
    ts = datetime(2026, 11, 30, tzinfo=UTC)
    notionals = match_once_notionals(
        [
            ("fp-shared", Decimal("100")),
            ("fp-shared", Decimal("100")),
            ("fp-other", Decimal("50")),
        ]
    )
    assert notionals == [Decimal("100"), Decimal("50")]
    result = produce_single_trade_core(
        SingleTradeCoreInputs(
            price=Decimal("0.5"),
            size_shares=Decimal("20"),
            notional_usdc=Decimal("10"),
            exposure_increases=True,
            trade_ts=ts,
            end_date=None,
            market_notionals_fp_once=notionals,
            market_volume_fp_once=sum(notionals, start=Decimal(0)),
        )
    )
    assert result.values["size_vs_market_median_24h"] == Decimal("0.133333")
    assert result.values["size_vs_volume_24h"] == Decimal("0.066667")


def test_match_once_notionals_collapses_shared_fingerprint() -> None:
    values = match_once_notionals(
        [
            ("fp-a", Decimal("100")),
            ("fp-a", Decimal("100")),
            ("fp-b", Decimal("50")),
        ]
    )
    assert values == [Decimal("100"), Decimal("50")]


def test_merge_core_payload_keeps_strength() -> None:
    payload = merge_core_payload(
        {"strength": "strong"},
        core_values={"bet_outcome_prob": Decimal("0.4")},
        core_status="ok",
        field_status={"bet_outcome_prob": FIELD_OK},
    )
    assert payload["strength"] == "strong"
    assert payload["core"]["status"] == "ok"
    assert payload["core"]["fields"]["bet_outcome_prob"] == "0.4"
    assert payload["core"]["field_status"]["bet_outcome_prob"] == FIELD_OK


@pytest.mark.asyncio
async def test_live_as_of_immutable_fully_enriched_gains_core() -> None:
    engine, factory, _ = await memory_factory()
    ts = stamp()
    async with factory() as session:
        trade = trade_row(observation_id="obs-core", trade_ts=ts, price="0.40", size="1000")
        session.add(trade)
        session.add(
            market_row(
                condition_id="cond-1",
                known_at=ts - timedelta(hours=1),
                raw_market_json={"endDate": "2026-11-25T14:00:00Z"},
            )
        )
        await session.flush()
        archive = ArchiveSettings(ARCHIVE_ENABLED=True, ARCHIVE_FEATURING_ENABLED=True)
        context = ArmContext(
            session=session,
            trade=trade,
            archive=archive,
            ledger=BudgetLedger.from_settings(archive),
        )
        trade.receipt_status = "ok"
        await apply_observation_fingerprint(context, receipt_status="ok")
        live = (
            await session.execute(
                select(TradeFeaturesModel).where(TradeFeaturesModel.observation_id == "obs-core")
            )
        ).scalar_one()
        assert live.order_as_of_contract == "live_as_of"
        live_payload = _as_payload_dict(live.payload)
        assert live_payload["strength"] == "weak"
        assert live_payload["core"]["status"] == "ok"
        assert live_payload["core"]["fields"]["bet_outcome_prob"] == "0.40"
        assert live_payload["core"]["fields"]["secs_to_deadline"] == 7200.0
        assert live_payload["core"]["fields"]["could_outcome_be_knowable"] is True
        assert live_payload["core"]["fields"]["is_deadline_contract"] is False
        assert live_payload["core"]["fields"]["proposal_pending"] is False
        assert live_payload["core"]["field_status"]["bet_outcome_prob"] == FIELD_OK
        assert "price_before_24h" in live_payload["core"]["field_status"]
        frozen = dict(live_payload)
        trade.log_index = 3
        await apply_observation_fingerprint(context, receipt_status="ok")
        from polymarket_insider_tracker.ingestor.archive.enrichment_arms import (
            materialize_fully_enriched_after_arms,
        )

        await materialize_fully_enriched_after_arms(context)
        rows = (
            (
                await session.execute(
                    select(TradeFeaturesModel).where(
                        TradeFeaturesModel.observation_id == "obs-core"
                    )
                )
            )
            .scalars()
            .all()
        )
        by_contract = {row.order_as_of_contract: row for row in rows}
        assert by_contract["live_as_of"].payload == frozen
        fully = _as_payload_dict(by_contract["fully_enriched"].payload)
        assert fully["strength"] == "strong"
        assert fully["core"]["fields"]["bet_outcome_prob"] == "0.40"
        assert fully["core"]["fields"]["secs_to_deadline"] == 7200.0
    await engine.dispose()
