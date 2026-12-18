"""Market-context Core producers (knowability, deadline, rebuilt tape)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal

from polymarket_insider_tracker.constants import (
    REGIME_NO_PRIVATE_EDGE,
    REGIME_PRIVATE_EDGE,
    REGIME_PRIVATE_FACTOR_LEGACY,
    REGIME_PRIVATE_SETTLEMENT_LEGACY,
    REGIME_UNKNOWN,
)
from polymarket_insider_tracker.ingestor.archive.core_bias import (
    BIAS_PRIOR_PRINTS_LIMIT,
    BIAS_REGIME_UNMAPPED,
    BIAS_SIBLING_PRICES_MISSING,
    EXPLAINED_PRIOR_PRINT_ABSENT,
    EXPLAINED_VOLUME_WINDOW_EMPTY,
    FIELD_OK,
    STATUS_DEGRADED,
)
from polymarket_insider_tracker.ingestor.archive.market_context_core import (
    PRIOR_PRINTS_LOOKBACK,
    MarketContextCoreInputs,
    TapePricePrint,
    blocked_price_before_lags,
    could_outcome_be_knowable,
    is_deadline_contract,
    outcome_rank_in_event,
    produce_market_context_core,
    proposal_pending,
    stabilize_prior_prints,
    yes_equivalent_price,
)


def test_prior_prints_lookback_exceeds_24h_lag() -> None:
    assert timedelta(hours=24) < PRIOR_PRINTS_LOOKBACK


def test_price_before_24h_fills_from_print_just_beyond_24h() -> None:
    ts = datetime(2026, 11, 30, 12, tzinfo=UTC)
    prints = [
        TapePricePrint(ts - timedelta(hours=25), "tok", Decimal("0.33"), "fp-old"),
    ]
    result = produce_market_context_core(
        MarketContextCoreInputs(
            trade_ts=ts,
            trade_price=Decimal("0.42"),
            trade_token_id="tok",
            regime=REGIME_PRIVATE_EDGE,
            question="Will it rain?",
            end_date_present=False,
            raw_market_json=None,
            token_outcomes={"tok": {"outcome": "Yes"}},
            volume_notionals_1h_fp_once=[],
            volume_notionals_24h_fp_once=[],
            prior_prints_fp_once=prints,
        )
    )
    assert result.values["price_before_24h"] == Decimal("0.330000")
    assert result.field_status["price_before_24h"] == FIELD_OK


def test_could_outcome_be_knowable_by_regime() -> None:
    assert could_outcome_be_knowable(None) is None
    assert could_outcome_be_knowable(REGIME_UNKNOWN) is None
    assert could_outcome_be_knowable(REGIME_PRIVATE_EDGE) is True
    assert could_outcome_be_knowable(REGIME_NO_PRIVATE_EDGE) is False
    assert could_outcome_be_knowable(REGIME_PRIVATE_SETTLEMENT_LEGACY) is None
    assert could_outcome_be_knowable(REGIME_PRIVATE_FACTOR_LEGACY) is None


def test_deadline_and_proposal_helpers() -> None:
    assert is_deadline_contract("Will X happen by Friday?", end_date_present=True) is True
    assert is_deadline_contract("Who wins?", end_date_present=False) is False
    assert proposal_pending({"umaResolutionStatuses": ["proposed"]}) is True
    assert proposal_pending({"umaResolutionStatuses": '["proposed", "proposed"]'}) is True
    assert proposal_pending({"umaResolutionStatus": "proposed"}) is True
    assert proposal_pending({"umaResolutionStatuses": "[]"}) is False
    assert proposal_pending({"umaResolutionStatuses": []}) is False


def test_outcome_rank_in_event_favourite_is_one() -> None:
    prices = {"fav": Decimal("0.80"), "dog": Decimal("0.20")}
    assert outcome_rank_in_event("fav", prices) == 1
    assert outcome_rank_in_event("dog", prices) == 2
    assert outcome_rank_in_event("missing", prices) is None
    assert outcome_rank_in_event("only", {"only": Decimal("0.5")}) == 1


def test_yes_equivalent_folds_no_leg() -> None:
    outcomes = {
        "yes-tok": {"outcome": "Yes"},
        "no-tok": {"outcome": "No"},
    }
    assert yes_equivalent_price(
        Decimal("0.2"),
        source_token_id="no-tok",
        target_token_id="yes-tok",
        token_outcomes=outcomes,
    ) == Decimal("0.8")


def test_stabilize_prior_prints_is_order_independent() -> None:
    ts = datetime(2026, 11, 30, 12, tzinfo=UTC)
    shared_ts = ts - timedelta(minutes=30)
    disordered = [
        TapePricePrint(shared_ts, "tok", Decimal("0.829647"), "fp-a", "obs-z"),
        TapePricePrint(shared_ts, "tok", Decimal("0.830000"), "fp-a", "obs-a"),
        TapePricePrint(ts - timedelta(hours=2), "tok", Decimal("0.35"), "fp-b", "obs-b"),
    ]
    reversed_rows = list(reversed(disordered))
    assert stabilize_prior_prints(disordered) == stabilize_prior_prints(reversed_rows)
    assert stabilize_prior_prints(disordered)[0].price == Decimal("0.830000")
    assert stabilize_prior_prints(disordered)[0].observation_id == "obs-a"


def test_market_context_volumes_and_price_before() -> None:
    ts = datetime(2026, 11, 30, 12, tzinfo=UTC)
    prints = stabilize_prior_prints(
        [
            TapePricePrint(ts - timedelta(minutes=30), "tok", Decimal("0.40"), "fp-a"),
            TapePricePrint(ts - timedelta(minutes=30), "tok", Decimal("0.40"), "fp-a"),
            TapePricePrint(ts - timedelta(hours=2), "tok", Decimal("0.35"), "fp-b"),
            TapePricePrint(ts - timedelta(hours=30), "tok", Decimal("0.31"), "fp-c"),
        ]
    )
    result = produce_market_context_core(
        MarketContextCoreInputs(
            trade_ts=ts,
            trade_price=Decimal("0.42"),
            trade_token_id="tok",
            regime=REGIME_PRIVATE_EDGE,
            question="Will it rain by noon?",
            end_date_present=True,
            raw_market_json={
                "umaResolutionStatuses": [],
                "clobTokenIds": '["tok", "other"]',
                "outcomePrices": '["0.42", "0.58"]',
            },
            token_outcomes={"tok": {"outcome": "Yes"}},
            volume_notionals_1h_fp_once=[Decimal("10"), Decimal("5")],
            volume_notionals_24h_fp_once=[Decimal("10"), Decimal("5"), Decimal("20")],
            prior_prints_fp_once=prints,
        )
    )
    assert result.status == "ok"
    assert result.values["could_outcome_be_knowable"] is True
    assert result.values["is_deadline_contract"] is True
    assert result.values["proposal_pending"] is False
    assert result.values["outcome_rank_in_event"] == 2
    assert result.field_status["outcome_rank_in_event"] == FIELD_OK
    assert result.values["volume_1h_rebuilt"] == Decimal("15.000000")
    assert result.values["volume_24h_rebuilt"] == Decimal("35.000000")
    assert result.values["price_before_1m"] == Decimal("0.400000")
    assert result.values["price_before_1h"] == Decimal("0.350000")
    assert result.values["price_before_24h"] == Decimal("0.310000")
    assert result.values["price_drift_1h"] == Decimal("0.070000")
    assert result.field_status["price_before_24h"] == FIELD_OK


def test_outcome_rank_missing_prices_is_explained_null() -> None:
    ts = datetime(2026, 11, 30, 12, tzinfo=UTC)
    result = produce_market_context_core(
        MarketContextCoreInputs(
            trade_ts=ts,
            trade_price=Decimal("0.5"),
            trade_token_id="tok",
            regime=REGIME_PRIVATE_EDGE,
            question="Q",
            end_date_present=False,
            raw_market_json={"umaResolutionStatuses": []},
            token_outcomes=None,
            volume_notionals_1h_fp_once=[],
            volume_notionals_24h_fp_once=[],
            prior_prints_fp_once=[],
        )
    )
    assert result.status == "ok"
    assert result.values["outcome_rank_in_event"] is None
    assert result.field_status["outcome_rank_in_event"] == BIAS_SIBLING_PRICES_MISSING
    assert result.values["volume_1h_rebuilt"] is None
    assert result.field_status["volume_1h_rebuilt"] == EXPLAINED_VOLUME_WINDOW_EMPTY
    assert result.field_status["volume_24h_rebuilt"] == EXPLAINED_VOLUME_WINDOW_EMPTY


def test_absent_prior_print_is_explained_not_ok() -> None:
    ts = datetime(2026, 11, 30, 12, tzinfo=UTC)
    result = produce_market_context_core(
        MarketContextCoreInputs(
            trade_ts=ts,
            trade_price=Decimal("0.42"),
            trade_token_id="tok",
            regime=REGIME_PRIVATE_EDGE,
            question="Will it rain?",
            end_date_present=False,
            raw_market_json=None,
            token_outcomes={"tok": {"outcome": "Yes"}},
            volume_notionals_1h_fp_once=[],
            volume_notionals_24h_fp_once=[],
            prior_prints_fp_once=[],
        )
    )
    assert result.status == "ok"
    assert result.values["price_before_1m"] is None
    assert result.values["price_before_1h"] is None
    assert result.values["price_before_24h"] is None
    assert result.values["price_drift_1h"] is None
    assert result.field_status["price_before_1m"] == EXPLAINED_PRIOR_PRINT_ABSENT
    assert result.field_status["price_before_1h"] == EXPLAINED_PRIOR_PRINT_ABSENT
    assert result.field_status["price_before_24h"] == EXPLAINED_PRIOR_PRINT_ABSENT
    assert result.field_status["price_drift_1h"] == EXPLAINED_PRIOR_PRINT_ABSENT


def test_prior_prints_limit_nulls_blocked_lags() -> None:
    ts = datetime(2026, 11, 30, 12, tzinfo=UTC)
    prints = [
        TapePricePrint(ts - timedelta(minutes=30), "tok", Decimal("0.40"), "fp-a"),
        TapePricePrint(ts - timedelta(hours=2), "tok", Decimal("0.35"), "fp-b"),
    ]
    result = produce_market_context_core(
        MarketContextCoreInputs(
            trade_ts=ts,
            trade_price=Decimal("0.42"),
            trade_token_id="tok",
            regime=REGIME_PRIVATE_EDGE,
            question="Will it rain?",
            end_date_present=False,
            raw_market_json=None,
            token_outcomes={"tok": {"outcome": "Yes"}},
            volume_notionals_1h_fp_once=[],
            volume_notionals_24h_fp_once=[],
            prior_prints_fp_once=prints,
            prior_prints_truncated=True,
        )
    )
    assert result.status == STATUS_DEGRADED
    assert result.values["price_before_1m"] == Decimal("0.400000")
    assert result.values["price_before_1h"] == Decimal("0.350000")
    assert result.values["price_before_24h"] is None
    assert result.field_status["price_before_1m"] == FIELD_OK
    assert result.field_status["price_before_1h"] == FIELD_OK
    assert result.field_status["price_before_24h"] == BIAS_PRIOR_PRINTS_LIMIT
    assert result.field_status["price_drift_1h"] == FIELD_OK


def test_blocked_price_before_lags_lists_only_hidden_cutoffs() -> None:
    ts = datetime(2026, 11, 30, 12, tzinfo=UTC)
    prints = [
        TapePricePrint(ts - timedelta(minutes=30), "tok", Decimal("0.40"), "fp-a"),
        TapePricePrint(ts - timedelta(hours=2), "tok", Decimal("0.35"), "fp-b"),
    ]
    assert blocked_price_before_lags(truncated=False, prints=prints, trade_ts=ts) == ()
    blocked = blocked_price_before_lags(truncated=True, prints=prints, trade_ts=ts)
    assert blocked == (timedelta(hours=24),)


def test_supplemented_prints_clear_24h_prior_prints_limit() -> None:
    """Hot-market dual-query: once a print at/before 24h exists, limit bias clears."""
    ts = datetime(2026, 11, 30, 12, tzinfo=UTC)
    prints = [
        TapePricePrint(ts - timedelta(minutes=30), "tok", Decimal("0.40"), "fp-a"),
        TapePricePrint(ts - timedelta(hours=2), "tok", Decimal("0.35"), "fp-b"),
        TapePricePrint(ts - timedelta(hours=25), "tok", Decimal("0.30"), "fp-c"),
    ]
    result = produce_market_context_core(
        MarketContextCoreInputs(
            trade_ts=ts,
            trade_price=Decimal("0.42"),
            trade_token_id="tok",
            regime=REGIME_PRIVATE_EDGE,
            question="Will it rain?",
            end_date_present=False,
            raw_market_json=None,
            token_outcomes={"tok": {"outcome": "Yes"}},
            volume_notionals_1h_fp_once=[],
            volume_notionals_24h_fp_once=[],
            prior_prints_fp_once=prints,
            prior_prints_truncated=False,
        )
    )
    assert result.values["price_before_24h"] == Decimal("0.300000")
    assert result.field_status["price_before_24h"] == FIELD_OK


def test_legacy_regime_marks_could_outcome_unmapped() -> None:
    ts = datetime(2026, 11, 30, 12, tzinfo=UTC)
    result = produce_market_context_core(
        MarketContextCoreInputs(
            trade_ts=ts,
            trade_price=Decimal("0.5"),
            trade_token_id="tok",
            regime=REGIME_PRIVATE_SETTLEMENT_LEGACY,
            question="Q",
            end_date_present=False,
            raw_market_json=None,
            token_outcomes=None,
            volume_notionals_1h_fp_once=[],
            volume_notionals_24h_fp_once=[],
            prior_prints_fp_once=[],
        )
    )
    assert result.status == STATUS_DEGRADED
    assert result.values["could_outcome_be_knowable"] is None
    assert result.field_status["could_outcome_be_knowable"] == BIAS_REGIME_UNMAPPED
