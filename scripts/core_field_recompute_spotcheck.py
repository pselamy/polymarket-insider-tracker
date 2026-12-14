#!/usr/bin/env python3
"""Disposable Core recompute-vs-stored spot-check (single-trade + market-context).

Requires ``--i-am-using-disposable-db``. Never point at burn-in.

``--dry-run``: synthetic edge suite (CI-safe, no Postgres).
Live path: load ``trade_features.payload["core"]`` (prefer ``fully_enriched``),
recompute from admitted
``trades`` (+ FP match-once windows + trade-time markets), write a receipt under
``specs/010-featured-core-features/evidence/``.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

from sqlalchemy import bindparam, create_engine, text
from sqlalchemy.engine import Engine

from polymarket_insider_tracker.archive_feature_pin import (
    mismatch_message,
    report_feature_version,
)
from polymarket_insider_tracker.config import ArchiveSettings
from polymarket_insider_tracker.ingestor.archive.archive_wallet_core import (
    ArchiveWalletPriorFill,
    produce_archive_wallet_core,
)
from polymarket_insider_tracker.ingestor.archive.core_bias import combine_producer_results
from polymarket_insider_tracker.ingestor.archive.core_order import sorted_by_tape_order
from polymarket_insider_tracker.ingestor.archive.core_producers import ProducerResult
from polymarket_insider_tracker.ingestor.archive.core_v2_audit import end_date_from_raw_market
from polymarket_insider_tracker.ingestor.archive.funding_cluster_core import ClusterMarketFill
from polymarket_insider_tracker.ingestor.archive.funding_cluster_query import (
    exact_funder_cohort_sync,
    payload_first_funder,
)
from polymarket_insider_tracker.ingestor.archive.market_context_core import (
    PRIOR_PRINTS_LIMIT,
    PRIOR_PRINTS_LOOKBACK,
    PRIOR_PRINTS_ORDER_SQL,
    MarketContextCoreInputs,
    TapePricePrint,
    produce_market_context_core,
    stabilize_prior_prints,
)
from polymarket_insider_tracker.ingestor.archive.same_side_burst_core import (
    SameSideBurstInputs,
    SameSideFill,
    produce_same_side_burst_core,
)
from polymarket_insider_tracker.ingestor.archive.single_trade_core import (
    SingleTradeCoreInputs,
    compare_core_fields,
    match_once_notionals,
    produce_single_trade_core,
    stringify_core_fields,
)
from polymarket_insider_tracker.ingestor.archive.wallet_funding_core import (
    WalletFundingCoreInputs,
    produce_wallet_funding_core,
)
from polymarket_insider_tracker.ingestor.archive.wallet_in_market_core import (
    WalletInMarketFill,
    WalletInMarketInputs,
    produce_wallet_in_market_core,
)
from polymarket_insider_tracker.storage.database_url import normalize_database_url

_EVIDENCE = (
    Path(__file__).resolve().parents[1] / "specs" / "010-featured-core-features" / "evidence"
)

_FEATURES_SELECT_LIVE = text("""
    SELECT
      tf.observation_id,
      tf.order_as_of_contract,
      tf.feature_version,
      tf.payload,
      t.side,
      t.price,
      t.size_shares,
      t.notional_usdc,
      t.trade_ts,
      t.condition_id,
      t.token_id,
      t.proxy_wallet,
      t.block_number,
      t.log_index,
      t.fill_fingerprint,
      t.archive_start_at,
      t.wallet_hydrate_status,
      t.funding_lookup_status
    FROM trade_features tf
    JOIN trades t
      ON t.observation_id = tf.observation_id
     AND t.trade_ts = tf.trade_ts
    WHERE tf.payload -> 'core' IS NOT NULL
      AND tf.feature_version = :feature_version
      AND tf.order_as_of_contract = 'live_as_of'
    ORDER BY t.trade_ts DESC
    LIMIT :limit_n
    """)

_FEATURES_SELECT_FULLY = text("""
    SELECT
      tf.observation_id,
      tf.order_as_of_contract,
      tf.feature_version,
      tf.payload,
      t.side,
      t.price,
      t.size_shares,
      t.notional_usdc,
      t.trade_ts,
      t.condition_id,
      t.token_id,
      t.proxy_wallet,
      t.block_number,
      t.log_index,
      t.fill_fingerprint,
      t.archive_start_at,
      t.wallet_hydrate_status,
      t.funding_lookup_status
    FROM trade_features tf
    JOIN trades t
      ON t.observation_id = tf.observation_id
     AND t.trade_ts = tf.trade_ts
    WHERE tf.payload -> 'core' IS NOT NULL
      AND tf.feature_version = :feature_version
      AND tf.order_as_of_contract = 'fully_enriched'
    ORDER BY t.trade_ts DESC
    LIMIT :limit_n
    """)

_FEATURES_SELECT_PREFER_FULLY = text("""
    WITH ranked AS (
      SELECT
        tf.observation_id,
        tf.order_as_of_contract,
        tf.feature_version,
        tf.payload,
        t.side,
        t.price,
        t.size_shares,
        t.notional_usdc,
        t.trade_ts,
        t.condition_id,
        t.token_id,
        t.proxy_wallet,
        t.block_number,
        t.log_index,
        t.fill_fingerprint,
        t.archive_start_at,
        t.wallet_hydrate_status,
        t.funding_lookup_status,
        ROW_NUMBER() OVER (
          PARTITION BY tf.observation_id, tf.trade_ts
          ORDER BY
            CASE tf.order_as_of_contract
              WHEN 'fully_enriched' THEN 0
              WHEN 'live_as_of' THEN 1
              ELSE 2
            END,
            tf.materialized_at DESC
        ) AS rn
      FROM trade_features tf
      JOIN trades t
        ON t.observation_id = tf.observation_id
       AND t.trade_ts = tf.trade_ts
      WHERE tf.payload -> 'core' IS NOT NULL
        AND tf.feature_version = :feature_version
        AND tf.order_as_of_contract IN ('fully_enriched', 'live_as_of')
    )
    SELECT
      observation_id,
      order_as_of_contract,
      feature_version,
      payload,
      side,
      price,
      size_shares,
      notional_usdc,
      trade_ts,
      condition_id,
      token_id,
      proxy_wallet,
      block_number,
      log_index,
      fill_fingerprint,
      archive_start_at,
      wallet_hydrate_status,
      funding_lookup_status
    FROM ranked
    WHERE rn = 1
    ORDER BY trade_ts DESC
    LIMIT :limit_n
    """)

_WINDOW_SELECT = text("""
    SELECT fill_fingerprint, notional_usdc
    FROM trades
    WHERE condition_id = :condition_id
      AND trade_ts >= :window_start
      AND trade_ts < :trade_ts
      AND fill_fingerprint IS NOT NULL
    """)

_PRINTS_SELECT = text(f"""
    SELECT trade_ts, token_id, price, fill_fingerprint, observation_id
    FROM trades
    WHERE condition_id = :condition_id
      AND trade_ts >= :window_start
      AND trade_ts < :trade_ts
      AND fill_fingerprint IS NOT NULL
    ORDER BY {PRIOR_PRINTS_ORDER_SQL}
    LIMIT {PRIOR_PRINTS_LIMIT}
    """)

_MARKET_SELECT = text("""
    SELECT question, info_knowability_regime, token_outcomes, raw_market_json
    FROM markets
    WHERE condition_id = :condition_id
      AND known_at <= :trade_ts
    ORDER BY known_at DESC
    LIMIT 1
    """)


def main(argv: Sequence[str] | None = None) -> int:
    args = _parser().parse_args(list(argv) if argv is not None else None)
    if not args.i_am_using_disposable_db:
        return _fail("refusing: pass --i-am-using-disposable-db after confirming scratch Postgres")
    feature_version = args.feature_version or ArchiveSettings().feature_version
    report_feature_version(feature_version)
    pinned = mismatch_message(feature_version, expect=args.expect_feature_version)
    if pinned is not None:
        return _fail(pinned)
    if args.dry_run:
        return _run_dry()
    if not args.database_url:
        return _fail("DATABASE_URL / --database-url is required for live recompute")
    return _run_live(
        args.database_url,
        limit=args.limit,
        feature_version=feature_version,
        analysis_surface=args.analysis_surface,
    )


def _run_dry() -> int:
    report = _synthetic_edge_report()
    mismatch_n = len(report["mismatches"])
    print(f"dry_run ok cases={report['case_count']} mismatches={mismatch_n}")
    return 0 if mismatch_n == 0 else 1


def _run_live(database_url: str, *, limit: int, feature_version: str, analysis_surface: str) -> int:
    try:
        url = normalize_database_url(database_url)
    except Exception as exc:
        return _fail(str(exc))
    engine = create_engine(url)
    try:
        report = _live_report(
            engine,
            limit=limit,
            host_hint=_host_hint(database_url),
            feature_version=feature_version,
            analysis_surface=analysis_surface,
        )
    finally:
        engine.dispose()
    path = _write_receipt(report)
    print(
        f"wrote {path} feature_version={feature_version} "
        f"rows={report['row_count']} mismatches={len(report['mismatches'])}"
    )
    return 1 if report["mismatches"] else 0


def _synthetic_edge_report() -> dict[str, Any]:
    mismatches = _case_mismatches(_edge_cases(), produce_single_trade_core)
    mismatches.extend(_case_mismatches(_market_context_edge_cases(), produce_market_context_core))
    mismatches.extend(
        _case_mismatches(_wallet_in_market_edge_cases(), produce_wallet_in_market_core)
    )
    mismatches.extend(_case_mismatches(_same_side_burst_edge_cases(), produce_same_side_burst_core))
    case_count = (
        len(_edge_cases())
        + len(_market_context_edge_cases())
        + len(_wallet_in_market_edge_cases())
        + len(_same_side_burst_edge_cases())
    )
    return {
        "checked_at": datetime.now(UTC).isoformat(),
        "mode": "dry_run",
        "case_count": case_count,
        "mismatches": mismatches,
        "notes": [
            "secs_to_deadline uses trade-time markets endDate when present",
            "market-context: knowability/deadline/proposal + FP-once volumes/price_before",
            "§5 wallet inventory VWAP + first-entry rank by tape order",
            "§6 same-side windows exclude subject; burst null when <3 wallets",
        ],
    }


def _case_mismatches(cases: Sequence[Mapping[str, Any]], producer: Any) -> list[dict[str, Any]]:
    mismatches: list[dict[str, Any]] = []
    for case in cases:
        result = producer(case["inputs"])
        field_diffs = compare_core_fields(case["expected_fields"], result.values)
        status_ok = result.status == case["expected_status"]
        if field_diffs or not status_ok:
            mismatches.append(
                {
                    "case": case["name"],
                    "status_ok": status_ok,
                    "observed_status": result.status,
                    "field_diffs": field_diffs,
                }
            )
    return mismatches


def _edge_cases() -> list[dict[str, Any]]:
    ts = datetime(2026, 11, 30, tzinfo=UTC)
    shared = match_once_notionals(
        [("fp-shared", Decimal("100")), ("fp-shared", Decimal("100")), ("fp-b", Decimal("50"))]
    )
    return [
        {
            "name": "buy_happy",
            "inputs": SingleTradeCoreInputs(
                price=Decimal("0.25"),
                size_shares=Decimal("100"),
                notional_usdc=Decimal("25"),
                exposure_increases=True,
                trade_ts=ts,
                end_date=ts + timedelta(hours=2),
                market_notionals_fp_once=[Decimal("10"), Decimal("20")],
                market_volume_fp_once=Decimal("30"),
            ),
            "expected_status": "ok",
            "expected_fields": {
                "bet_outcome_prob": Decimal("0.25"),
                "payoff_multiple": Decimal("4.000000"),
                "max_profit_usdc": Decimal("75.000000"),
                "size_vs_market_median_24h": Decimal("1.666667"),
                "size_vs_volume_24h": Decimal("0.833333"),
                "secs_to_deadline": 7200.0,
            },
        },
        {
            "name": "sell_nulls_prob_family",
            "inputs": SingleTradeCoreInputs(
                price=Decimal("0.40"),
                size_shares=Decimal("50"),
                notional_usdc=Decimal("20"),
                exposure_increases=False,
                trade_ts=ts,
                end_date=ts + timedelta(hours=1),
                market_notionals_fp_once=[Decimal("10")],
                market_volume_fp_once=Decimal("10"),
            ),
            "expected_status": "ok",
            "expected_fields": {
                "bet_outcome_prob": None,
                "payoff_multiple": None,
                "max_profit_usdc": None,
                "size_vs_market_median_24h": Decimal("2.000000"),
                "size_vs_volume_24h": Decimal("2.000000"),
                "secs_to_deadline": 3600.0,
            },
        },
        {
            "name": "price_zero_nulls_payoff",
            "inputs": SingleTradeCoreInputs(
                price=Decimal("0"),
                size_shares=Decimal("10"),
                notional_usdc=Decimal("0"),
                exposure_increases=True,
                trade_ts=ts,
                end_date=None,
                market_notionals_fp_once=[],
                market_volume_fp_once=None,
            ),
            "expected_status": "ok",
            "expected_fields": {
                "bet_outcome_prob": Decimal("0"),
                "payoff_multiple": None,
                "max_profit_usdc": Decimal("10.000000"),
                "size_vs_market_median_24h": None,
                "size_vs_volume_24h": None,
                "secs_to_deadline": None,
            },
        },
        {
            "name": "price_one_zero_profit",
            "inputs": SingleTradeCoreInputs(
                price=Decimal("1"),
                size_shares=Decimal("8"),
                notional_usdc=Decimal("8"),
                exposure_increases=True,
                trade_ts=ts,
                end_date=None,
                market_notionals_fp_once=[Decimal("8")],
                market_volume_fp_once=Decimal("8"),
            ),
            "expected_status": "ok",
            "expected_fields": {
                "bet_outcome_prob": Decimal("1"),
                "payoff_multiple": Decimal("1.000000"),
                "max_profit_usdc": Decimal("0.000000"),
                "size_vs_market_median_24h": Decimal("1.000000"),
                "size_vs_volume_24h": Decimal("1.000000"),
                "secs_to_deadline": None,
            },
        },
        {
            "name": "shared_fp_denominator",
            "inputs": SingleTradeCoreInputs(
                price=Decimal("0.5"),
                size_shares=Decimal("20"),
                notional_usdc=Decimal("10"),
                exposure_increases=True,
                trade_ts=ts,
                end_date=None,
                market_notionals_fp_once=shared,
                market_volume_fp_once=sum(shared, start=Decimal(0)),
            ),
            "expected_status": "ok",
            "expected_fields": {
                "bet_outcome_prob": Decimal("0.5"),
                "payoff_multiple": Decimal("2.000000"),
                "max_profit_usdc": Decimal("10.000000"),
                "size_vs_market_median_24h": Decimal("0.133333"),
                "size_vs_volume_24h": Decimal("0.066667"),
                "secs_to_deadline": None,
            },
        },
        {
            "name": "wash_reject",
            "inputs": SingleTradeCoreInputs(
                price=Decimal("0.5"),
                size_shares=Decimal("10"),
                notional_usdc=Decimal("5"),
                exposure_increases=True,
                trade_ts=ts,
                end_date=None,
                market_notionals_fp_once=[Decimal("5")],
                market_volume_fp_once=Decimal("5"),
                wash_cleaned_denominator=True,
            ),
            "expected_status": "rejected_wash_denominator",
            "expected_fields": {
                "bet_outcome_prob": None,
                "payoff_multiple": None,
                "max_profit_usdc": None,
                "size_vs_market_median_24h": None,
                "size_vs_volume_24h": None,
                "secs_to_deadline": None,
            },
        },
    ]


def _market_context_edge_cases() -> list[dict[str, Any]]:
    ts = datetime(2026, 11, 30, 12, tzinfo=UTC)
    prints = stabilize_prior_prints(
        [
            TapePricePrint(ts - timedelta(minutes=30), "tok", Decimal("0.40"), "fp-a"),
            TapePricePrint(ts - timedelta(hours=2), "tok", Decimal("0.35"), "fp-b"),
            TapePricePrint(ts - timedelta(hours=30), "tok", Decimal("0.31"), "fp-c"),
        ]
    )
    return [
        {
            "name": "market_context_happy",
            "inputs": MarketContextCoreInputs(
                trade_ts=ts,
                trade_price=Decimal("0.42"),
                trade_token_id="tok",
                regime="private_edge_possible",
                question="Will it rain by noon?",
                end_date_present=True,
                raw_market_json={"umaResolutionStatuses": []},
                token_outcomes={"tok": {"outcome": "Yes"}},
                volume_notionals_1h_fp_once=[Decimal("10"), Decimal("5")],
                volume_notionals_24h_fp_once=[Decimal("10"), Decimal("5"), Decimal("20")],
                prior_prints_fp_once=prints,
            ),
            "expected_status": "ok",
            "expected_fields": {
                "could_outcome_be_knowable": True,
                "is_deadline_contract": True,
                "proposal_pending": False,
                "outcome_rank_in_event": None,
                "volume_1h_rebuilt": Decimal("15.000000"),
                "volume_24h_rebuilt": Decimal("35.000000"),
                "price_before_1m": Decimal("0.400000"),
                "price_before_1h": Decimal("0.350000"),
                "price_before_24h": Decimal("0.310000"),
                "price_drift_1h": Decimal("0.070000"),
            },
        }
    ]


def _wallet_fill(
    *,
    minutes: int,
    obs: str,
    wallet: str = "w1",
    side: str = "BUY",
    price: str = "0.40",
    size: str = "10",
) -> WalletInMarketFill:
    ts = datetime(2026, 11, 30, 12, tzinfo=UTC) + timedelta(minutes=minutes)
    return WalletInMarketFill(
        trade_ts=ts,
        observation_id=obs,
        proxy_wallet=wallet,
        side=side,
        token_id="tok",
        price=Decimal(price),
        size_shares=Decimal(size),
        block_number=minutes,
    )


def _wallet_in_market_edge_cases() -> list[dict[str, Any]]:
    earlier = _wallet_fill(minutes=0, obs="obs-1", price="0.40")
    subject = _wallet_fill(minutes=10, obs="obs-2", price="0.50")
    other = _wallet_fill(minutes=5, obs="obs-o", wallet="w2", price="0.45", size="5")
    return [
        {
            "name": "wallet_in_market_avg_and_rank",
            "inputs": WalletInMarketInputs(
                subject_wallet="w1",
                subject_token_id="tok",
                subject_side="BUY",
                subject_observation_id="obs-2",
                wallet_fills=[earlier, subject],
                side_first_entries=[earlier, other],
            ),
            "expected_status": "ok",
            "expected_fields": {
                "fills_in_market_so_far": 2,
                "avg_entry_price": Decimal("0.450000"),
                "wallet_entry_rank": 1,
            },
        }
    ]


def _same_side_fill(*, minutes: int, obs: str, wallet: str, notional: str = "100") -> SameSideFill:
    ts = datetime(2026, 11, 30, 12, tzinfo=UTC) + timedelta(minutes=minutes)
    return SameSideFill(
        trade_ts=ts,
        observation_id=obs,
        proxy_wallet=wallet,
        notional_usdc=Decimal(notional),
        fill_fingerprint=obs,
        block_number=minutes,
        log_index=0,
    )


def _same_side_burst_edge_cases() -> list[dict[str, Any]]:
    a = _same_side_fill(minutes=0, obs="a", wallet="w1")
    b = _same_side_fill(minutes=10, obs="b", wallet="w2")
    c = _same_side_fill(minutes=20, obs="c", wallet="w3")
    return [
        {
            "name": "same_side_burst_origin",
            "inputs": SameSideBurstInputs(
                subject_wallet="w3",
                subject_observation_id="c",
                subject_trade_ts=c.trade_ts,
                matching_side_fills=[a, b, c],
            ),
            "expected_status": "ok",
            "expected_fields": {
                "same_side_wallets_5m": 0,
                "same_side_wallets_30m": 2,
                "same_side_wallets_2h": 2,
                "burst_notional_2h": Decimal("300.000000"),
                "burst_id": "a",
                "is_burst_originator": False,
                "secs_after_burst_start": float(20 * 60),
            },
        }
    ]


def _live_report(
    engine: Engine,
    *,
    limit: int,
    host_hint: str,
    feature_version: str,
    analysis_surface: str,
) -> dict[str, Any]:
    rows = _load_feature_rows(
        engine, limit=limit, feature_version=feature_version, analysis_surface=analysis_surface
    )
    mismatches: list[dict[str, Any]] = []
    for row in rows:
        observed = _stored_core_fields(row["payload"])
        recomputed = _recompute_row(engine, row)
        diffs = compare_core_fields(recomputed.values, observed)
        status_obs = _stored_core_status(row["payload"])
        honesty_obs = _stored_field_status(row["payload"])
        honesty_diffs = compare_core_fields(recomputed.field_status, honesty_obs)
        if diffs or honesty_diffs or recomputed.status != status_obs:
            mismatches.append(
                {
                    "observation_id": row["observation_id"],
                    "order_as_of_contract": row["order_as_of_contract"],
                    "field_diffs": diffs,
                    "field_status_diffs": honesty_diffs,
                    "expected_status": recomputed.status,
                    "observed_status": status_obs,
                    "expected": stringify_core_fields(recomputed.values),
                    "observed": stringify_core_fields(observed),
                    "expected_field_status": dict(recomputed.field_status),
                    "observed_field_status": honesty_obs,
                }
            )
    return {
        "checked_at": datetime.now(UTC).isoformat(),
        "mode": "live",
        "database_host_hint": host_hint,
        "feature_version": feature_version,
        "analysis_surface": analysis_surface,
        "order_contract_counts": _order_contract_counts(rows),
        "row_count": len(rows),
        "mismatch_count": len(mismatches),
        "mismatches": mismatches[:50],
        "notes": [
            "secs_to_deadline from markets.raw_market_json endDate at known_at<=trade_ts",
            "denominators use fill_fingerprint match-once prior windows admitted tape",
            "market-context fields included under feature_version b.v3+",
            "field_status honesty reasons required under feature_version b.v4+",
            "§5/§6 wallet-in-market + same-side burst under feature_version b.v6+",
            "gated wallet/funding Core status fields under feature_version b.v7+",
            "exact market cluster + funded_by_prior_winner under feature_version b.v8+",
            "scoped to feature_version so legacy rows are excluded",
        ],
    }


def _load_feature_rows(
    engine: Engine, *, limit: int, feature_version: str, analysis_surface: str
) -> list[dict[str, Any]]:
    select_sql = _features_select_sql(analysis_surface)
    with engine.connect() as conn:
        result = conn.execute(select_sql, {"limit_n": limit, "feature_version": feature_version})
        return [dict(row._mapping) for row in result]


def _features_select_sql(analysis_surface: str):
    if analysis_surface == "live_as_of":
        return _FEATURES_SELECT_LIVE
    if analysis_surface == "fully_enriched":
        return _FEATURES_SELECT_FULLY
    return _FEATURES_SELECT_PREFER_FULLY


def _order_contract_counts(rows: Sequence[Mapping[str, Any]]) -> dict[str, int]:
    out: dict[str, int] = {}
    for row in rows:
        key = str(row.get("order_as_of_contract"))
        out[key] = out.get(key, 0) + 1
    return out


def _recompute_row(engine: Engine, row: Mapping[str, Any]) -> ProducerResult:
    notionals_24h = _window_notionals(
        engine,
        condition_id=str(row["condition_id"]),
        trade_ts=row["trade_ts"],
        hours=24,
    )
    notionals_1h = _window_notionals(
        engine,
        condition_id=str(row["condition_id"]),
        trade_ts=row["trade_ts"],
        hours=1,
    )
    volume = sum(notionals_24h, start=Decimal(0)) if notionals_24h else None
    market = _asof_market(
        engine,
        condition_id=str(row["condition_id"]),
        trade_ts=row["trade_ts"],
    )
    end_date = end_date_from_raw_market(None if market is None else market["raw_market_json"])
    side = str(row["side"] or "")
    core = produce_single_trade_core(
        SingleTradeCoreInputs(
            price=Decimal(str(row["price"])),
            size_shares=Decimal(str(row["size_shares"])),
            notional_usdc=Decimal(str(row["notional_usdc"])),
            exposure_increases=side.upper() == "BUY",
            trade_ts=row["trade_ts"],
            end_date=end_date,
            market_notionals_fp_once=notionals_24h,
            market_volume_fp_once=volume,
            wash_cleaned_denominator=False,
        )
    )
    market_context = _market_context_from_market(
        engine,
        row=row,
        market=market,
        notionals_1h=notionals_1h,
        notionals_24h=notionals_24h,
    )
    wallet_fills = _wallet_condition_fills(engine, row=row)
    side_fills = _side_token_fills(engine, row=row)
    wallet_in_market = produce_wallet_in_market_core(
        WalletInMarketInputs(
            subject_wallet=str(row["proxy_wallet"]),
            subject_token_id=str(row["token_id"]),
            subject_side=side,
            subject_observation_id=str(row["observation_id"]),
            wallet_fills=wallet_fills,
            side_first_entries=_first_entries(side_fills),
        )
    )
    same_side = produce_same_side_burst_core(
        SameSideBurstInputs(
            subject_wallet=str(row["proxy_wallet"]),
            subject_observation_id=str(row["observation_id"]),
            subject_trade_ts=row["trade_ts"],
            matching_side_fills=_as_same_side(side_fills),
        )
    )
    wallet_funding = _wallet_funding_from_row(engine, row=row)
    archive_wallet = _archive_wallet_from_row(engine, row=row, market=market)
    return combine_producer_results(
        core, market_context, wallet_in_market, same_side, wallet_funding, archive_wallet
    )


def _market_context_from_market(
    engine: Engine,
    *,
    row: Mapping[str, Any],
    market: Mapping[str, Any] | None,
    notionals_1h: list[Decimal],
    notionals_24h: list[Decimal],
) -> ProducerResult:
    prints, truncated = _prior_prints(
        engine,
        condition_id=str(row["condition_id"]),
        trade_ts=row["trade_ts"],
    )
    return produce_market_context_core(
        MarketContextCoreInputs(
            trade_ts=row["trade_ts"],
            trade_price=Decimal(str(row["price"])),
            trade_token_id=str(row["token_id"]),
            regime=None if market is None else market["info_knowability_regime"],
            question=None if market is None else market["question"],
            end_date_present=end_date_from_raw_market(
                None if market is None else market["raw_market_json"]
            )
            is not None,
            raw_market_json=None if market is None else market["raw_market_json"],
            token_outcomes=None if market is None else market["token_outcomes"],
            volume_notionals_1h_fp_once=notionals_1h,
            volume_notionals_24h_fp_once=notionals_24h,
            prior_prints_fp_once=prints,
            prior_prints_truncated=truncated,
        )
    )


_WALLET_FILLS_SELECT = text("""
    SELECT trade_ts, observation_id, proxy_wallet, side, token_id, price, size_shares,
           block_number, log_index, notional_usdc, fill_fingerprint
    FROM trades
    WHERE condition_id = :condition_id
      AND proxy_wallet = :proxy_wallet
      AND trade_ts <= :trade_ts
    """)

_SIDE_FILLS_SELECT = text("""
    SELECT trade_ts, observation_id, proxy_wallet, side, token_id, price, size_shares,
           block_number, log_index, notional_usdc, fill_fingerprint
    FROM trades
    WHERE condition_id = :condition_id
      AND token_id = :token_id
      AND side = :side
      AND trade_ts <= :trade_ts
    """)


def _wallet_condition_fills(engine: Engine, *, row: Mapping[str, Any]) -> list[WalletInMarketFill]:
    with engine.connect() as conn:
        result = conn.execute(
            _WALLET_FILLS_SELECT,
            {
                "condition_id": str(row["condition_id"]),
                "proxy_wallet": str(row["proxy_wallet"]),
                "trade_ts": row["trade_ts"],
            },
        )
        return [_row_to_wallet_fill(item) for item in result.all()]


def _side_token_fills(engine: Engine, *, row: Mapping[str, Any]) -> list[WalletInMarketFill]:
    with engine.connect() as conn:
        result = conn.execute(
            _SIDE_FILLS_SELECT,
            {
                "condition_id": str(row["condition_id"]),
                "token_id": str(row["token_id"]),
                "side": str(row["side"] or ""),
                "trade_ts": row["trade_ts"],
            },
        )
        return [_row_to_wallet_fill(item) for item in result.all()]


def _row_to_wallet_fill(item: tuple[object, ...]) -> WalletInMarketFill:
    (
        trade_ts,
        observation_id,
        proxy_wallet,
        side,
        token_id,
        price,
        size_shares,
        block_number,
        log_index,
        notional,
        fingerprint,
    ) = item
    return WalletInMarketFill(
        trade_ts=trade_ts,  # type: ignore[arg-type]
        observation_id=str(observation_id),
        proxy_wallet=str(proxy_wallet),
        side=str(side or ""),
        token_id=str(token_id),
        price=Decimal(str(price)),
        size_shares=Decimal(str(size_shares)),
        block_number=int(block_number) if block_number is not None else None,
        log_index=int(log_index) if log_index is not None else None,
        notional_usdc=Decimal(str(notional)) if notional is not None else Decimal(0),
        fill_fingerprint=str(fingerprint) if fingerprint is not None else "",
    )


def _first_entries(fills: Sequence[WalletInMarketFill]) -> list[WalletInMarketFill]:
    ordered = sorted_by_tape_order(list(fills))
    seen: set[str] = set()
    out: list[WalletInMarketFill] = []
    for fill in ordered:
        if fill.proxy_wallet in seen:
            continue
        seen.add(fill.proxy_wallet)
        out.append(fill)
    return out


def _as_same_side(fills: Sequence[WalletInMarketFill]) -> list[SameSideFill]:
    out: list[SameSideFill] = []
    for fill in fills:
        if not fill.fill_fingerprint:
            continue
        out.append(
            SameSideFill(
                trade_ts=fill.trade_ts,
                observation_id=fill.observation_id,
                proxy_wallet=fill.proxy_wallet,
                notional_usdc=fill.notional_usdc,
                fill_fingerprint=fill.fill_fingerprint,
                block_number=fill.block_number,
                log_index=fill.log_index,
            )
        )
    return out


_LATEST_WALLET_SELECT = text("""
    SELECT payload, wallet_hydrate_status, lifetime_is_first_trade
    FROM wallets
    WHERE proxy_wallet = :proxy_wallet
    ORDER BY known_at DESC
    LIMIT 1
    """)

_WALLET_ASOF_SELECT = text("""
    SELECT payload, wallet_hydrate_status, lifetime_is_first_trade
    FROM wallets
    WHERE proxy_wallet = :proxy_wallet
      AND known_at <= :trade_ts
    ORDER BY known_at DESC
    LIMIT 1
    """)

_LATEST_FUNDING_SELECT = text("""
    SELECT payload, funding_lookup_status, funding_source, first_funding_exact,
           owner_address, wallet_type
    FROM proxy_funding
    WHERE proxy_wallet = :proxy_wallet
    ORDER BY known_at DESC
    LIMIT 1
    """)


def _archive_wallet_from_row(
    engine: Engine, *, row: Mapping[str, Any], market: Mapping[str, Any] | None
) -> ProducerResult:
    priors = _archive_prior_fills(
        engine, proxy_wallet=str(row["proxy_wallet"]), trade_ts=row["trade_ts"]
    )
    return produce_archive_wallet_core(
        subject_event_id=_event_id_from_raw(
            None if market is None else market.get("raw_market_json")
        ),
        subject_series_slug=None if market is None else market.get("series_slug"),
        prior_fills=priors,
    )


def _archive_prior_fills(
    engine: Engine, *, proxy_wallet: str, trade_ts: datetime
) -> list[ArchiveWalletPriorFill]:
    with engine.connect() as conn:
        rows = conn.execute(
            text("""
                SELECT condition_id, fill_fingerprint, notional_usdc
                FROM trades
                WHERE proxy_wallet = :proxy_wallet
                  AND trade_ts < :trade_ts
                  AND fill_fingerprint IS NOT NULL
                ORDER BY trade_ts DESC,
                         block_number DESC NULLS FIRST,
                         log_index DESC NULLS FIRST,
                         observation_id DESC
                LIMIT 200
                """),
            {"proxy_wallet": proxy_wallet, "trade_ts": trade_ts},
        ).all()
    seen: set[str] = set()
    out: list[ArchiveWalletPriorFill] = []
    for cid, fp, notional in rows:
        if cid is None or fp is None or notional is None or str(fp) in seen:
            continue
        seen.add(str(fp))
        market = _asof_market(engine, condition_id=str(cid), trade_ts=trade_ts)
        out.append(
            ArchiveWalletPriorFill(
                event_id=_event_id_from_raw(
                    None if market is None else market.get("raw_market_json")
                ),
                series_slug=None if market is None else market.get("series_slug"),
                notional_usdc=Decimal(str(notional)),
            )
        )
    return out


def _event_id_from_raw(raw: object | None) -> str | None:
    if not isinstance(raw, dict):
        return None
    events = raw.get("events")
    if not isinstance(events, list) or not events:
        return None
    first = events[0]
    if not isinstance(first, dict):
        return None
    event_id = first.get("id")
    return str(event_id) if event_id is not None else None


def _wallet_funding_from_row(engine: Engine, *, row: Mapping[str, Any]) -> ProducerResult:
    wallet = _latest_wallet_dim(engine, proxy_wallet=str(row["proxy_wallet"]))
    funding = _latest_funding_dim(engine, proxy_wallet=str(row["proxy_wallet"]))
    hyd_status = _trade_arm_status(
        row.get("wallet_hydrate_status"),
        None if wallet is None else wallet.get("wallet_hydrate_status"),
    )
    fund_status = _trade_arm_status(
        row.get("funding_lookup_status"),
        None if funding is None else funding.get("funding_lookup_status"),
    )
    funding_bound = funding if _funding_arm_binds_payload(fund_status) else None
    wallet_bound = wallet if _hydrate_arm_binds_payload(hyd_status) else None
    archive_start = row.get("archive_start_at")
    cohort: tuple[str, ...] = ()
    market_fills: tuple[ClusterMarketFill, ...] = ()
    trade_ts = row.get("trade_ts")
    funder_wallet: dict[str, Any] | None = None
    if (
        funding_bound is not None
        and funding_bound.get("first_funding_exact") is True
        and trade_ts is not None
    ):
        funder = payload_first_funder(funding_bound.get("payload"))
        if funder is not None:
            with engine.connect() as conn:
                cohort = tuple(exact_funder_cohort_sync(conn, funder=funder, trade_ts=trade_ts))
            market_fills = _cluster_market_fills_sync(
                engine,
                condition_id=str(row["condition_id"]),
                trade_ts=trade_ts,
                members=(str(row["proxy_wallet"]), *cohort),
            )
            funder_wallet = _wallet_as_of_dim(engine, proxy_wallet=funder, trade_ts=trade_ts)
    fingerprint = row.get("fill_fingerprint")
    return produce_wallet_funding_core(
        WalletFundingCoreInputs(
            wallet_hydrate_status=hyd_status,
            funding_lookup_status=fund_status,
            archive_start_at=archive_start,
            trade_ts=trade_ts,
            trade_notional_usdc=row.get("notional_usdc"),
            hydrate_payload=None if wallet_bound is None else wallet_bound.get("payload"),
            funding_payload=None if funding_bound is None else funding_bound.get("payload"),
            funding_source=None if funding_bound is None else funding_bound.get("funding_source"),
            first_funding_exact=(
                None if funding_bound is None else funding_bound.get("first_funding_exact")
            ),
            owner_address=None if funding_bound is None else funding_bound.get("owner_address"),
            wallet_type=None if funding_bound is None else funding_bound.get("wallet_type"),
            wallet_created_at=(
                None if funding_bound is None else funding_bound.get("wallet_created_at")
            ),
            lifetime_is_first_trade=(
                None if wallet_bound is None else wallet_bound.get("lifetime_is_first_trade")
            ),
            subject_wallet=str(row["proxy_wallet"]),
            subject_token_id=str(row["token_id"]) if row.get("token_id") is not None else None,
            subject_fingerprint=str(fingerprint) if fingerprint else None,
            exact_funder_cohort=cohort,
            cluster_market_fills=market_fills,
            funder_hydrate_status=(
                None if funder_wallet is None else funder_wallet.get("wallet_hydrate_status")
            ),
            funder_hydrate_payload=None if funder_wallet is None else funder_wallet.get("payload"),
        )
    )


_CLUSTER_MARKET_FILLS = text("""
    SELECT proxy_wallet, token_id, notional_usdc, fill_fingerprint
    FROM trades
    WHERE condition_id = :condition_id
      AND trade_ts <= :trade_ts
      AND proxy_wallet IN :members
      AND fill_fingerprint IS NOT NULL
    """).bindparams(bindparam("members", expanding=True))


def _cluster_market_fills_sync(
    engine: Engine,
    *,
    condition_id: str,
    trade_ts: datetime,
    members: tuple[str, ...],
) -> tuple[ClusterMarketFill, ...]:
    if not members:
        return ()
    with engine.connect() as conn:
        rows = conn.execute(
            _CLUSTER_MARKET_FILLS,
            {
                "condition_id": condition_id,
                "trade_ts": trade_ts,
                "members": list(members),
            },
        ).all()
    out: list[ClusterMarketFill] = []
    for wallet, token_id, notional, fingerprint in rows:
        if wallet is None or token_id is None or notional is None or fingerprint is None:
            continue
        out.append(
            ClusterMarketFill(
                proxy_wallet=str(wallet),
                token_id=str(token_id),
                notional_usdc=Decimal(str(notional)),
                fill_fingerprint=str(fingerprint),
            )
        )
    return tuple(out)


def _latest_wallet_dim(engine: Engine, *, proxy_wallet: str) -> dict[str, Any] | None:
    with engine.connect() as conn:
        row = conn.execute(_LATEST_WALLET_SELECT, {"proxy_wallet": proxy_wallet}).mappings().first()
        return dict(row) if row is not None else None


def _wallet_as_of_dim(
    engine: Engine, *, proxy_wallet: str, trade_ts: datetime
) -> dict[str, Any] | None:
    with engine.connect() as conn:
        row = (
            conn.execute(_WALLET_ASOF_SELECT, {"proxy_wallet": proxy_wallet, "trade_ts": trade_ts})
            .mappings()
            .first()
        )
        return dict(row) if row is not None else None


def _latest_funding_dim(engine: Engine, *, proxy_wallet: str) -> dict[str, Any] | None:
    with engine.connect() as conn:
        row = (
            conn.execute(_LATEST_FUNDING_SELECT, {"proxy_wallet": proxy_wallet}).mappings().first()
        )
        return dict(row) if row is not None else None


def _asof_market(engine: Engine, *, condition_id: str, trade_ts: datetime) -> dict[str, Any] | None:
    with engine.connect() as conn:
        row = (
            conn.execute(_MARKET_SELECT, {"condition_id": condition_id, "trade_ts": trade_ts})
            .mappings()
            .first()
        )
    return dict(row) if row is not None else None


def _window_notionals(
    engine: Engine, *, condition_id: str, trade_ts: datetime, hours: int
) -> list[Decimal]:
    window_start = trade_ts - timedelta(hours=hours)
    with engine.connect() as conn:
        result = conn.execute(
            _WINDOW_SELECT,
            {
                "condition_id": condition_id,
                "window_start": window_start,
                "trade_ts": trade_ts,
            },
        )
        pairs = [
            (str(fp), Decimal(str(n))) for fp, n in result.all() if fp is not None and n is not None
        ]
    return match_once_notionals(pairs)


def _prior_prints(
    engine: Engine, *, condition_id: str, trade_ts: datetime
) -> tuple[list[TapePricePrint], bool]:
    window_start = trade_ts - PRIOR_PRINTS_LOOKBACK
    with engine.connect() as conn:
        result = conn.execute(
            _PRINTS_SELECT,
            {
                "condition_id": condition_id,
                "window_start": window_start,
                "trade_ts": trade_ts,
            },
        )
        rows: list[TapePricePrint] = []
        for trade_ts_row, token_id, price, fingerprint, observation_id in result.all():
            if fingerprint is None or price is None or token_id is None:
                continue
            rows.append(
                TapePricePrint(
                    trade_ts=trade_ts_row,
                    token_id=str(token_id),
                    price=Decimal(str(price)),
                    fill_fingerprint=str(fingerprint),
                    observation_id=str(observation_id),
                )
            )
    truncated = len(rows) >= PRIOR_PRINTS_LIMIT
    return stabilize_prior_prints(rows), truncated


def _stored_core_fields(payload: object) -> dict[str, Any]:
    core = _core_object(payload)
    fields = core.get("fields") if core else None
    if not isinstance(fields, dict):
        return {}
    return dict(fields)


def _stored_core_status(payload: object) -> str | None:
    core = _core_object(payload)
    if core is None:
        return None
    status = core.get("status")
    return str(status) if status is not None else None


def _stored_field_status(payload: object) -> dict[str, str]:
    core = _core_object(payload)
    raw = core.get("field_status") if core else None
    if not isinstance(raw, dict):
        return {}
    return {str(key): str(value) for key, value in raw.items()}


def _core_object(payload: object) -> dict[str, Any] | None:
    if not isinstance(payload, dict):
        return None
    core = payload.get("core")
    return core if isinstance(core, dict) else None


def _write_receipt(report: dict[str, Any]) -> Path:
    _EVIDENCE.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    path = _EVIDENCE / f"core-field-recompute-{stamp}.json"
    path.write_text(json.dumps(report, indent=2, default=str) + "\n", encoding="utf-8")
    return path


def _host_hint(url: str) -> str:
    try:
        return urlsplit(url).hostname or "unknown"
    except Exception:
        return "unknown"


def _trade_arm_status(trade_status: str | None, dimension_status: str | None) -> str | None:
    """Prefer trade arm status; fall back to dimension status if trade arm is unset."""
    return trade_status or dimension_status


def _funding_arm_binds_payload(status: str | None) -> bool:
    return status in {"hit", "partial"}


def _hydrate_arm_binds_payload(status: str | None) -> bool:
    return status == "hit"


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database-url", default="")
    parser.add_argument("--limit", type=int, default=500)
    parser.add_argument(
        "--analysis-surface",
        choices=("prefer_fully_enriched", "fully_enriched", "live_as_of"),
        default="prefer_fully_enriched",
        help=(
            "Which stored snapshot contract to verify against. "
            "Default prefers fully_enriched, falling back to live_as_of per row."
        ),
    )
    parser.add_argument(
        "--feature-version",
        default="",
        help="Defaults to ArchiveSettings / ARCHIVE_FEATURE_VERSION",
    )
    parser.add_argument(
        "--expect-feature-version",
        default="",
        help="Refuse unless resolved feature_version equals this pin",
    )
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--i-am-using-disposable-db", action="store_true")
    return parser


def _fail(message: str) -> int:
    print(message, file=sys.stderr)
    return 2


if __name__ == "__main__":
    if "--database-url" not in sys.argv and os.environ.get("DATABASE_URL"):
        sys.argv.extend(["--database-url", os.environ["DATABASE_URL"]])
    raise SystemExit(main())
