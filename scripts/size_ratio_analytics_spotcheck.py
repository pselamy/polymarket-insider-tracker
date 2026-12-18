#!/usr/bin/env python3
"""Historical analytics for retired Core field size_vs_market_median_24h.

Core omits this field at feature_version b.v15+. Point --feature-version at a
pre-retirement pin (e.g. b.v14) to study stored FE rows.
"""

from __future__ import annotations

import argparse
import json
import math
import os
import statistics
import sys
from datetime import datetime, timezone
from typing import Any

from sqlalchemy import create_engine, text

from polymarket_insider_tracker.storage.database import normalize_database_url

_MIN_PRIORS_USABLE = 5
_RETIRED_FROM_MINOR = 15


def _core_omits_size_median(feature_version: str) -> bool:
    if not feature_version.startswith("b.v"):
        return False
    try:
        return int(feature_version[3:]) >= _RETIRED_FROM_MINOR
    except ValueError:
        return False


def _parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--i-am-using-disposable-db", action="store_true", required=True)
    p.add_argument(
        "--feature-version",
        default=os.environ.get("ARCHIVE_FEATURE_VERSION", "b.v14"),
        help="Must be a pre-retirement pin that still stored the field (default b.v14).",
    )
    p.add_argument("--limit", type=int, default=5000)
    p.add_argument("--mark")
    p.add_argument("--end")
    return p.parse_args()


def main() -> int:
    args = _parse_args()
    if _core_omits_size_median(args.feature_version):
        print(
            json.dumps(
                {
                    "error": "size_vs_market_median_24h retired from Core",
                    "feature_version": args.feature_version,
                    "retired_from": f"b.v{_RETIRED_FROM_MINOR}",
                    "hint": "Pass --feature-version b.v14 (or earlier) for historical rows.",
                },
                indent=2,
            ),
            file=sys.stderr,
        )
        return 2
    rows = _load_rows(args)
    out = _build_report(rows)
    print(json.dumps(out, indent=2))
    return 0


def _load_rows(args: argparse.Namespace) -> list[Any]:
    engine = create_engine(normalize_database_url(os.environ["DATABASE_URL"]))
    where, params = _where_clause(args)
    sql = text(
        f"""
        SELECT t.notional_usdc::float AS notional,
               tf.payload->'core'->'fields'->>'size_vs_market_median_24h' AS ratio
        FROM trades t
        JOIN trade_features tf
          ON tf.observation_id = t.observation_id AND tf.trade_ts = t.trade_ts
        WHERE {' AND '.join(where)}
        ORDER BY t.observed_at DESC
        LIMIT :lim
        """
    )
    with engine.connect() as conn:
        return list(conn.execute(sql, params).mappings())


def _where_clause(args: argparse.Namespace) -> tuple[list[str], dict[str, object]]:
    where = [
        "tf.feature_version = :fv",
        "tf.order_as_of_contract = 'fully_enriched'",
        "t.featuring_reason = 'eligible'",
        "t.receipt_status IN ('ok', 'partial')",
    ]
    params: dict[str, object] = {"fv": args.feature_version, "lim": args.limit}
    if args.mark:
        where.append("t.observed_at >= :mark")
        params["mark"] = args.mark
    if args.end:
        where.append("t.observed_at < :end")
        params["end"] = args.end
    return where, params


def _build_report(rows: list[Any]) -> dict[str, Any]:
    notionals = [float(r["notional"]) for r in rows if r["notional"] is not None]
    peer_med = statistics.median(notionals) if notionals else None
    raw, logs, peers = _ratio_series(rows, peer_med)
    return {
        "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "n_rows": len(rows),
        "n_raw": len(raw),
        "raw": _summarize(raw),
        "log10_1p": _summarize(logs),
        "peer_eligible_median_ratio": _summarize(peers),
        "peer_median_notional": peer_med,
        "raw_gt_10": sum(1 for x in raw if x > 10),
        "min_priors_usable": _MIN_PRIORS_USABLE,
        "contract": "specs/010-featured-core-features/contracts/size-ratio-analytics.md",
    }


def _ratio_series(
    rows: list[Any], peer_med: float | None
) -> tuple[list[float], list[float], list[float]]:
    raw: list[float] = []
    logs: list[float] = []
    peers: list[float] = []
    for r in rows:
        _append_ratio_row(r, peer_med, raw=raw, logs=logs, peers=peers)
    return raw, logs, peers


def _append_ratio_row(
    row: Any,
    peer_med: float | None,
    *,
    raw: list[float],
    logs: list[float],
    peers: list[float],
) -> None:
    if row["ratio"] in (None, ""):
        return
    ratio = float(row["ratio"])
    raw.append(ratio)
    logs.append(math.log10(1.0 + ratio))
    if peer_med and peer_med > 0 and row["notional"] is not None:
        peers.append(float(row["notional"]) / peer_med)


def _summarize(xs: list[float]) -> dict[str, float | int | None]:
    if not xs:
        return {"n": 0, "p50": None, "p90": None, "max": None}
    xs = sorted(xs)
    return {
        "n": len(xs),
        "p50": xs[len(xs) // 2],
        "p90": xs[max(0, int(0.9 * len(xs)) - 1)],
        "max": xs[-1],
    }


if __name__ == "__main__":
    sys.exit(main())
