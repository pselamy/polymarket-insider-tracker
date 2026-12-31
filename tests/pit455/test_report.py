from __future__ import annotations

import json
from collections import Counter
from dataclasses import replace
from decimal import Decimal
from typing import TYPE_CHECKING

import pytest
from hypothesis import given
from hypothesis import strategies as st
from scripts.pit455.group import episodes
from scripts.pit455.replay import Assessment
from scripts.pit455.report import (
    MarketReport,
    PeriodReport,
    comparison_decision,
    short_address,
    study_report,
)
from tests.pit455.test_replay import OTHER, START, WALLET, page, trade

from polymarket_insider_tracker.ingestor.trade_row_v2 import parse_v2_trade_row
from polymarket_insider_tracker.ingestor.trade_rows import TradeObservation
from polymarket_insider_tracker.shapes import string_keyed

if TYPE_CHECKING:

    from scripts.pit455.cli import Study
    from scripts.pit455.protocol import Seal

from scripts.pit455.pages import Query, Walk
from scripts.pit455.protocol import STRIKE, Market


def assessment(
    second: int,
    index: int,
    *,
    age: int | None = 0,
    side: str = "BUY",
    size: int = 500,
    score: str = "0.450",
    proxy: str = "0.780",
    token: str = "123",
) -> Assessment:
    address = f"0x{index + 1:040x}"
    raw = {**trade(second, index + 1, wallet=address, side=side, size=size), "token_id": token}
    observation = parse_v2_trade_row(raw, now=second)
    if not isinstance(observation, TradeObservation):
        raise ValueError(f"invalid invented trade: {observation.field}")
    return Assessment(observation, age, Decimal(score), Decimal(proxy))


@pytest.fixture
def target(seal: Seal) -> Market:
    return seal.target


@pytest.mark.parametrize(
    ("case", "count", "size", "age", "side", "token", "expected"),
    [
        ("yes", 10, 500, 0, "BUY", "123", [(START, "yes")]),
        ("no", 10, 500, 0, "SELL", "123", [(START, "no")]),
        ("sell-no", 10, 500, 0, "SELL", "456", [(START, "yes")]),
        ("buy-no", 10, 500, 0, "BUY", "456", [(START, "no")]),
        ("too-few", 9, 600, 0, "BUY", "123", []),
        ("too-small", 10, 499, 0, "BUY", "123", []),
        ("unknown", 10, 500, None, "BUY", "123", []),
        ("boundary", 10, 500, 172_800, "BUY", "123", [(START, "yes")]),
        ("old", 10, 500, 172_801, "BUY", "123", []),
        ("unmapped", 10, 500, 0, "BUY", "789", []),
    ],
)
def test_group_needs_new_addresses_and_net_notional_in_one_direction(
    target: Market,
    case: str,
    count: int,
    size: int,
    age: int | None,
    side: str,
    token: str,
    expected: list[tuple[int, str]],
) -> None:
    # Arrange
    rows = [
        assessment(START, index, age=age, side=side, size=size, token=token)
        for index in range(count)
    ]

    # Act
    observed = list(episodes(rows, target))

    # Assert
    assert observed == expected, case


@pytest.mark.parametrize(("gap", "expected"), [(3_600, [(START + 3_600, "yes")]), (3_601, [])])
def test_group_window_includes_both_endpoints(
    target: Market, gap: int, expected: list[tuple[int, str]]
) -> None:
    # Arrange
    rows = [assessment(START, index) for index in range(9)]
    rows.append(assessment(START + gap, 9))

    # Act / Assert
    assert list(episodes(rows, target)) == expected


def test_group_expiry_follows_the_age_limit_at_the_end_of_each_batch(target: Market) -> None:
    # Arrange
    rows = [assessment(START, index, age=172_800) for index in range(9)]
    rows.append(assessment(START + 1, 9))

    # Act / Assert
    assert list(episodes(rows, target)) == []


def test_a_wallets_opposing_fill_nets_before_the_batch_can_flag(target: Market) -> None:
    # Arrange
    rows = [assessment(START, index) for index in range(10)]
    rows.append(assessment(START, 9, side="SELL"))

    # Act / Assert
    assert list(episodes(rows, target)) == []


@given(st.integers(10, 20))
def test_group_reports_one_episode_until_the_window_clears(count: int) -> None:
    # Arrange

    market = Market("invented", "invented", "invented", 123, 0, "123", "456")
    rows = [assessment(START + step, index) for step in (0, 1, 3_603) for index in range(count)]

    # Act / Assert
    assert list(episodes(rows, market)) == [(START, "yes"), (START + 3_603, "yes")]


def test_threshold_and_near_miss_counts_expose_unknown_age(target: Market) -> None:
    # Arrange

    rows = [
        assessment(START, 0, score="0.449", proxy="0.779"),
        assessment(START, 1, score="0.450", proxy="0.780"),
        assessment(START, 2, age=None, score="0.400", proxy="0.799"),
    ]

    # Act
    result = PeriodReport(rows, Counter(), target).summary()

    # Assert
    assert (result["at_threshold"], result["near_misses"]) == (
        {
            "0.400": {
                "default": counts(3),
                "wallet_proxy": counts(2),
            },
            "0.450": {
                "default": counts(1),
                "wallet_proxy": counts(2),
            },
            "0.730": {
                "default": counts(0),
                "wallet_proxy": counts(2),
            },
            "0.780": {
                "default": counts(0),
                "wallet_proxy": counts(1),
            },
            "0.800": {
                "default": counts(0),
                "wallet_proxy": counts(0),
            },
        },
        {"default": near(2), "wallet_proxy": near(1)},
    )


def counts(flagged: int) -> dict[str, int]:
    return {
        "flagged_accounts": flagged,
        "flagged_trades": flagged,
        "unknown_age_accounts": 1,
        "unknown_age_trades": 1,
    }


def near(near_miss: int) -> dict[str, int]:
    return {
        "near_miss_accounts": near_miss,
        "near_miss_trades": near_miss,
        "unknown_age_accounts": 1,
        "unknown_age_trades": 1,
    }


def test_reporting_uses_a_distinct_before_uncertain_and_after_bucket(target: Market) -> None:
    # Arrange
    strike = int(STRIKE.timestamp())
    rows = [
        assessment(strike + offset, index) for index, offset in enumerate([-901, -900, 900, 901])
    ]

    # Act
    periods = MarketReport("cuba", "case", rows, target, strike + 1_000).periods

    # Assert
    assert {name: len(section.rows) for name, section in periods.items()} == {
        "all": 4,
        "before": 1,
        "uncertain": 2,
        "after": 1,
    }


def test_scores_rank_each_account_once_with_deterministic_ties(target: Market) -> None:
    # Arrange
    rows = [
        assessment(START, 1, score="0.450", proxy="0.770"),
        assessment(START, 0, score="0.450", proxy="0.750"),
        assessment(START + 1, 0, score="0.400", proxy="0.780"),
        assessment(START + 1, 2, age=None, score="0.400", proxy="0.400"),
    ]

    # Act
    ranked = PeriodReport(rows, Counter(), target).summary()["ranked_accounts"]

    # Assert
    assert ranked == [
        {
            "account": "0x000000…0001",
            "default_rank": 1,
            "default_max": "0.450",
            "wallet_proxy_rank": 1,
            "wallet_proxy_max_lower_bound": "0.780",
            "wallet_age_known": True,
        },
        {
            "account": "0x000000…0002",
            "default_rank": 2,
            "default_max": "0.450",
            "wallet_proxy_rank": 2,
            "wallet_proxy_max_lower_bound": "0.770",
            "wallet_age_known": True,
        },
        {
            "account": "0x000000…0003",
            "default_rank": 3,
            "default_max": "0.400",
            "wallet_proxy_rank": 3,
            "wallet_proxy_max_lower_bound": "0.400",
            "wallet_age_known": None,
        },
    ]


@pytest.mark.parametrize(
    ("flagged", "first_label", "expected"),
    [
        (1, "comparison", (False, False, False)),
        (2, "comparison", (True, True, True)),
        (2, "independent_event", (None, None, None)),
    ],
)
def test_the_nuisance_rule_uses_two_of_five_comparisons(
    seal: Seal, flagged: int, first_label: str, expected: tuple[bool | None, ...]
) -> None:
    # Arrange
    cluster = [assessment(START, index) for index in range(10)]
    controls = [
        MarketReport(
            str(index),
            selection.label,
            cluster if index < flagged else [],
            selection.market,
            START + 1,
        )
        for index, selection in enumerate(seal.controls)
    ]
    controls[0] = replace(controls[0], label=first_label)

    # Act
    result = comparison_decision(controls)

    # Assert
    assert (
        result.get("default_research_exceeds_limit"),
        result.get("wallet_proxy_exceeds_limit_on_known_histories"),
        result.get("group_exceeds_limit_on_observed_inputs"),
    ) == expected


async def test_report_compares_all_six_markets_and_only_exposes_shortened_addresses(
    job: Study, seal: Seal
) -> None:
    # Arrange
    strike = int(STRIKE.timestamp())
    markets = [seal.target, *(entry.market for entry in seal.controls)]
    for market in markets:
        participants = (
            {**trade(strike - 901, 1, wallet=WALLET, size=1), "condition_id": market.condition},
            {**trade(strike + 901, 2, wallet=OTHER, size=2), "condition_id": market.condition},
        )
        Walk(job.folder, Query("condition", market.condition)).save(page(*participants))
        Walk(job.folder, Query("condition", market.condition, taker_only=True)).save(
            page(*participants)
        )

    # Act
    publication = json.dumps(await study_report(job, seal), ensure_ascii=False)
    required = (
        "comparison_5",
        short_address(WALLET),
        short_address(OTHER),
        "ranked_accounts",
        "Cuba case",
        "unknown_age_accounts",
        "The production threshold of 0.800 cannot be reached in this replay.",
    )
    forbidden = (WALLET, OTHER, str(strike - 901), str(strike + 901), "price", "outcome_token")

    # Assert
    assert (
        [value for value in required if value not in publication],
        [value for value in forbidden if value in publication],
    ) == ([], [])


@pytest.mark.parametrize(("trade_count", "expected"), [(0, None), (2, 500.0), (4, 250.0)])
def test_flag_rates_use_the_observed_participant_denominator(
    target: Market, trade_count: int, expected: float | None
) -> None:
    # Arrange
    rows = [
        assessment(START, index, score="0.450" if index == 0 else "0.400")
        for index in range(trade_count)
    ]

    # Act
    summary = PeriodReport(rows, Counter(), target).summary()

    # Assert
    rates = string_keyed(summary["rates"]) or {}
    thresholds = string_keyed(rates.get("at_threshold")) or {}
    at_default = string_keyed(thresholds.get("0.450")) or {}
    assert at_default.get("default") == {
        "per_1000_trades": expected,
        "per_account": None if expected is None else expected / 1000,
    }


def test_partial_history_does_not_make_a_wallet_or_group_nuisance_decision(seal: Seal) -> None:
    # Arrange
    controls = [
        MarketReport("control", selection.label, [], selection.market, START + 1)
        for selection in seal.controls
    ]
    controls[0] = replace(controls[0], rows=[assessment(START, 0, age=None)])

    # Act
    result = comparison_decision(controls)

    # Assert
    assert (
        result["status"],
        result["wallet_proxy_exceeds_limit_on_known_histories"],
        result["group_exceeds_limit_on_observed_inputs"],
    ) == ("partial_inputs", None, None)
