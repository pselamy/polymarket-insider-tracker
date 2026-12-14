#!/usr/bin/env python3
"""Scratch-only: fill ``markets.series_slug`` from nested Gamma JSON already stored.

Warm historically copied only top-level ``seriesSlug``. Gamma often nests the
slug under ``events[0].seriesSlug`` / ``events[0].series[0].slug``.

Default mode **in-place** updates existing rows so as-of-at-``trade_ts`` Core
joins see the corrected slug (extract bug fix, not a new market fact).

Optional ``--append`` writes a new ``known_at=now()`` version (tip/latest only;
does not fix historical as-of Core).

Requires ``--i-am-using-disposable-db``. Never burn-in.
"""

from __future__ import annotations

import argparse
import asyncio
import os
import sys
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from typing import Any

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from polymarket_insider_tracker.ingestor.archive.gamma_market_fields import gamma_series_slug
from polymarket_insider_tracker.ingestor.archive.markets import append_market_version
from polymarket_insider_tracker.storage.database import create_async_db_engine
from polymarket_insider_tracker.storage.repos import MarketsRepository

_SELECT_NULL_SERIES = text("""
    SELECT condition_id, known_at, token_outcomes, question, series_slug,
           info_knowability_regime, knowable_from, knowability_label_source,
           knowability_policy_version, knowability_confidence,
           knowability_model_version, source_version, raw_market_json
    FROM markets
    WHERE series_slug IS NULL
      AND raw_market_json IS NOT NULL
    ORDER BY condition_id, known_at DESC
    LIMIT :limit_n
    """)

_UPDATE_SERIES = text("""
    UPDATE markets
    SET series_slug = :series_slug
    WHERE condition_id = :condition_id
      AND known_at = :known_at
      AND series_slug IS NULL
    """)


def main(argv: Sequence[str] | None = None) -> int:
    args = _parser().parse_args(list(argv) if argv is not None else None)
    if not args.i_am_using_disposable_db:
        return _fail("refusing: pass --i-am-using-disposable-db after confirming scratch Postgres")
    url = args.database_url or os.environ.get("DATABASE_URL", "")
    if not url:
        return _fail("DATABASE_URL / --database-url required")
    mode = "append" if args.append else "in_place"
    if args.dry_run:
        return asyncio.run(_dry(url, limit=args.limit, mode=mode))
    return asyncio.run(_run(url, limit=args.limit, mode=mode))


async def _dry(database_url: str, *, limit: int, mode: str) -> int:
    engine = create_async_db_engine(database_url)
    factory = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with factory() as session:
            candidates = await _candidates(session, limit=limit)
        print(f"dry_run mode={mode} would set series_slug on {len(candidates)} market rows")
        for row in candidates[:20]:
            print(f"  {row['condition_id'][:16]}… @ {row['known_at']} → {row['series_slug']}")
        return 0
    finally:
        await engine.dispose()


async def _run(database_url: str, *, limit: int, mode: str) -> int:
    engine = create_async_db_engine(database_url)
    factory = async_sessionmaker(engine, expire_on_commit=False)
    changed = 0
    try:
        async with factory() as session:
            candidates = await _candidates(session, limit=limit)
            for row in candidates:
                ok = await (
                    _append_one(session, row) if mode == "append" else _update_one(session, row)
                )
                if ok:
                    changed += 1
            await session.commit()
        print(f"mode={mode} set series_slug on {changed}/{len(candidates)} market rows")
        return 0
    finally:
        await engine.dispose()


async def _candidates(session: AsyncSession, *, limit: int) -> list[dict[str, Any]]:
    rows = list((await session.execute(_SELECT_NULL_SERIES, {"limit_n": limit})).mappings())
    out: list[dict[str, Any]] = []
    for row in rows:
        raw = row["raw_market_json"]
        slug = gamma_series_slug(raw if isinstance(raw, dict) else None)
        if slug is None:
            continue
        item = dict(row)
        item["series_slug"] = slug
        out.append(item)
    return out


async def _update_one(session: AsyncSession, row: Mapping[str, Any]) -> bool:
    result = await session.execute(
        _UPDATE_SERIES,
        {
            "series_slug": str(row["series_slug"]),
            "condition_id": str(row["condition_id"]),
            "known_at": row["known_at"],
        },
    )
    return bool(result.rowcount)


async def _append_one(session: AsyncSession, row: Mapping[str, Any]) -> bool:
    stamp = datetime.now(UTC)
    written = await append_market_version(
        session,
        condition_id=str(row["condition_id"]),
        token_outcomes=row["token_outcomes"] if row["token_outcomes"] is not None else {},
        known_at=stamp,
        question=row["question"],
        series_slug=str(row["series_slug"]),
        info_knowability_regime=row["info_knowability_regime"],
        knowable_from=row["knowable_from"],
        knowability_label_source=row["knowability_label_source"],
        knowability_policy_version=row["knowability_policy_version"],
        knowability_confidence=(
            float(row["knowability_confidence"])
            if row["knowability_confidence"] is not None
            else None
        ),
        knowability_model_version=row["knowability_model_version"],
        source_version=row["source_version"],
        raw_market_json=row["raw_market_json"],
    )
    if written is None:
        return False
    latest = await MarketsRepository(session).latest(str(row["condition_id"]))
    return latest is not None and latest.series_slug == row["series_slug"]


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--i-am-using-disposable-db", action="store_true")
    parser.add_argument("--database-url", default=None)
    parser.add_argument("--limit", type=int, default=20000)
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument(
        "--append",
        action="store_true",
        help="Append known_at=now() versions instead of in-place extract fix",
    )
    return parser


def _fail(message: str) -> int:
    print(message, file=sys.stderr)
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
