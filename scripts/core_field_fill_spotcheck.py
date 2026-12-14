#!/usr/bin/env python3
"""Disposable Core field fill-rate receipt for a featuring cohort.

Requires ``--i-am-using-disposable-db``. Writes JSON under
``specs/010-featured-core-features/evidence/``.

Live path aggregates ``trade_features.payload["core"].fields`` and
``field_status`` for eligible trades (default: ``fully_enriched``).
Also reports ``markets.series_slug`` coverage for FE markets.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from collections import Counter
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

from sqlalchemy import create_engine, text

from polymarket_insider_tracker.storage.database_url import normalize_database_url

_EVIDENCE = (
    Path(__file__).resolve().parents[1] / "specs" / "010-featured-core-features" / "evidence"
)

_COHORT = text("""
    SELECT
      tf.observation_id,
      tf.trade_ts,
      tf.payload,
      m.series_slug AS market_series_slug
    FROM trade_features tf
    JOIN trades t
      ON t.observation_id = tf.observation_id AND t.trade_ts = tf.trade_ts
    LEFT JOIN LATERAL (
      SELECT series_slug
      FROM markets m2
      WHERE m2.condition_id = t.condition_id
        AND m2.known_at <= t.trade_ts
      ORDER BY m2.known_at DESC
      LIMIT 1
    ) m ON TRUE
    WHERE t.featuring_reason = 'eligible'
      AND t.receipt_status IN ('ok', 'partial')
      AND tf.order_as_of_contract = :contract
      AND (tf.feature_version = :feature_version OR :feature_version = '')
    ORDER BY tf.trade_ts DESC
    LIMIT :limit_n
    """)


def main(argv: Sequence[str] | None = None) -> int:
    args = _parser().parse_args(list(argv) if argv is not None else None)
    if not args.i_am_using_disposable_db:
        return _fail("refusing: pass --i-am-using-disposable-db after confirming scratch Postgres")
    if args.dry_run:
        sample = _aggregate(
            [
                {
                    "payload": {
                        "core": {
                            "fields": {"lifetime_trades": 3, "first_funder": None},
                            "field_status": {
                                "lifetime_trades": "ok",
                                "first_funder": "funding_lookup_miss",
                            },
                        }
                    },
                    "market_series_slug": None,
                }
            ]
        )
        print(json.dumps(sample, indent=2))
        return 0
    if not args.database_url:
        return _fail("DATABASE_URL / --database-url is required for live fill receipt")
    return _run_live(args)


def _run_live(args: argparse.Namespace) -> int:
    engine = create_engine(normalize_database_url(args.database_url))
    params = {
        "contract": args.order_as_of_contract,
        "feature_version": args.feature_version or "",
        "limit_n": args.limit,
    }
    with engine.connect() as conn:
        rows = list(conn.execute(_COHORT, params).mappings())
    receipt = _aggregate(rows)
    receipt["database_host"] = _host(args.database_url)
    receipt["order_as_of_contract"] = args.order_as_of_contract
    receipt["feature_version"] = args.feature_version
    path = _write_receipt(receipt, prefix=args.output_prefix)
    print(f"wrote {path} n={receipt['n']}")
    return 0


def _aggregate(rows: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    n = len(rows)
    fields: Counter[str] = Counter()
    fills: Counter[str] = Counter()
    status_counts: dict[str, Counter[str]] = {}
    ok_null: Counter[str] = Counter()
    series_present = 0
    for row in rows:
        if row.get("market_series_slug"):
            series_present += 1
        core = _core(row.get("payload"))
        values = core.get("fields") if isinstance(core.get("fields"), dict) else {}
        statuses = core.get("field_status") if isinstance(core.get("field_status"), dict) else {}
        keys = set(values) | set(statuses)
        for key in keys:
            fields[key] += 1
            val = values.get(key)
            if _filled(val):
                fills[key] += 1
            reason = statuses.get(key)
            if isinstance(reason, str):
                status_counts.setdefault(key, Counter())[reason] += 1
            if reason == "ok" and not _filled(val):
                ok_null[key] += 1
    field_stats: dict[str, Any] = {}
    for key in sorted(fields):
        fill_n = fills[key]
        field_stats[key] = {
            "fill": fill_n,
            "fill_pct": round(100.0 * fill_n / n, 1) if n else 0.0,
            "status": dict(status_counts.get(key, Counter())),
            "ok_null": ok_null.get(key, 0),
        }
    under = [k for k, v in field_stats.items() if v["fill_pct"] < 100.0]
    return {
        "generated_at": datetime.now(UTC).isoformat(),
        "n": n,
        "markets_with_series_slug": series_present,
        "markets_with_series_slug_pct": round(100.0 * series_present / n, 1) if n else 0.0,
        "fields_under_100_pct": len(under),
        "fields": field_stats,
    }


def _core(payload: object) -> dict[str, Any]:
    if not isinstance(payload, dict):
        return {}
    core = payload.get("core")
    return core if isinstance(core, dict) else {}


def _filled(val: object) -> bool:
    if val is None:
        return False
    if val is False:
        return True
    return not (isinstance(val, (str, list, dict)) and len(val) == 0)


def _write_receipt(receipt: dict[str, Any], *, prefix: str) -> Path:
    _EVIDENCE.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    path = _EVIDENCE / f"{prefix}-{stamp}.json"
    path.write_text(json.dumps(receipt, indent=2) + "\n")
    return path


def _host(database_url: str) -> str:
    parsed = urlsplit(database_url)
    return parsed.hostname or "(unknown)"


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--i-am-using-disposable-db", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--database-url", default=os.environ.get("DATABASE_URL"))
    parser.add_argument("--limit", type=int, default=5000)
    parser.add_argument("--order-as-of-contract", default="fully_enriched")
    parser.add_argument("--feature-version", default="")
    parser.add_argument("--output-prefix", default="core-field-fill")
    return parser


def _fail(message: str) -> int:
    print(f"error: {message}", file=sys.stderr)
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
