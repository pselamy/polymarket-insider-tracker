#!/usr/bin/env python3
"""Disposable Useful fingerprint / wash spot-check (never burn-in DB)."""

from __future__ import annotations

import argparse
import asyncio
import sys
from datetime import UTC, datetime
from pathlib import Path


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--i-am-using-disposable-db",
        action="store_true",
        help="Required safety latch: confirms target DB is disposable scratch.",
    )
    parser.add_argument(
        "--database-url",
        default="",
        help="Optional disposable Postgres URL (async). When set, runs a live query.",
    )
    parser.add_argument(
        "--receipt",
        type=Path,
        default=Path("specs/011-featured-useful-features/evidence")
        / f"useful-spotcheck-{datetime.now(UTC).strftime('%Y%m%dT%H%M%SZ')}.md",
    )
    args = parser.parse_args(argv)
    if not args.i_am_using_disposable_db:
        print("Refusing: pass --i-am-using-disposable-db (never burn-in).", file=sys.stderr)
        return 2
    lines = [
        "# Useful FP/wash spot-check receipt",
        "",
        f"- at: {datetime.now(UTC).isoformat()}",
        "- latch: --i-am-using-disposable-db",
    ]
    if args.database_url:
        summary = asyncio.run(_query_summary(args.database_url))
        lines.extend(["- mode: live disposable query", f"- summary: {summary}", ""])
    else:
        lines.extend(
            [
                "- mode: latch-only (no --database-url)",
                "- note: pass --database-url to query Useful payload presence on scratch DB",
                "",
            ]
        )
    args.receipt.parent.mkdir(parents=True, exist_ok=True)
    args.receipt.write_text("\n".join(lines), encoding="utf-8")
    print(f"wrote {args.receipt}")
    return 0


async def _query_summary(database_url: str) -> str:
    from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

    from polymarket_insider_tracker.storage.models import TradeFeaturesModel

    engine = create_async_engine(database_url)
    factory = async_sessionmaker(engine, expire_on_commit=False)
    try:
        rows = await _sample_feature_rows(factory, TradeFeaturesModel)
        return _payload_counts(rows)
    finally:
        await engine.dispose()


async def _sample_feature_rows(factory: object, model: object) -> list[object]:
    from sqlalchemy import select, text

    async with factory() as session:  # type: ignore[operator]
        await session.execute(text("SELECT 1"))
        result = await session.execute(select(model).limit(50))  # type: ignore[arg-type]
        return list(result.scalars().all())


def _payload_counts(rows: list[object]) -> str:
    with_useful = sum(1 for row in rows if _has_key(row, "useful"))
    with_core = sum(1 for row in rows if _has_key(row, "core"))
    return f"sampled={len(rows)} useful={with_useful} core={with_core}"


def _has_key(row: object, key: str) -> bool:
    payload = getattr(row, "payload", None)
    return isinstance(payload, dict) and key in payload


if __name__ == "__main__":
    raise SystemExit(main())
