#!/usr/bin/env python3
"""Scratch-only: rebuild stored ``fully_enriched`` Core from current trade + dim state.

Core snapshots are insert-only per ``(observation_id, trade_ts, feature_version,
order_as_of_contract)``. After wallet/funding arms upgrade dims, delete and
re-insert ``fully_enriched`` rows at the current ``feature_version`` so fill
receipts reflect new arms (does not touch frozen ``live_as_of``).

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

from polymarket_insider_tracker.archive_feature_pin import (
    mismatch_message,
    report_feature_version,
)
from polymarket_insider_tracker.config import ArchiveSettings
from polymarket_insider_tracker.ingestor.archive.core_snapshot_build import (
    build_core_producer_result,
)
from polymarket_insider_tracker.ingestor.archive.fingerprint import compute_fill_fingerprint
from polymarket_insider_tracker.ingestor.archive.trade_features import merge_core_payload
from polymarket_insider_tracker.storage.database import create_async_db_engine
from polymarket_insider_tracker.storage.models import TradeModel
from polymarket_insider_tracker.storage.repos import FeaturingEnrichmentRepository

_SELECT = text(
    """
    SELECT tf.observation_id, tf.trade_ts
    FROM trade_features tf
    INNER JOIN trades t
      ON t.observation_id = tf.observation_id AND t.trade_ts = tf.trade_ts
    WHERE t.featuring_reason = 'eligible'
      AND t.receipt_status IN ('ok', 'partial')
      AND tf.feature_version = :feature_version
      AND tf.order_as_of_contract = 'fully_enriched'
    ORDER BY tf.trade_ts DESC
    LIMIT :limit_n
    """
)

_DELETE_ONE = text(
    """
    DELETE FROM trade_features
    WHERE observation_id = :observation_id
      AND trade_ts = :trade_ts
      AND feature_version = :feature_version
      AND order_as_of_contract = 'fully_enriched'
    """
)


def main(argv: Sequence[str] | None = None) -> int:
    args = _parser().parse_args(list(argv) if argv is not None else None)
    if not args.i_am_using_disposable_db:
        return _fail("refusing: pass --i-am-using-disposable-db after confirming scratch Postgres")
    url = args.database_url or os.environ.get("DATABASE_URL", "")
    if not url:
        return _fail("DATABASE_URL / --database-url required")
    archive = ArchiveSettings()
    report_feature_version(archive.feature_version)
    pinned = mismatch_message(archive.feature_version, expect=args.expect_feature_version)
    if pinned is not None:
        return _fail(pinned)
    if args.dry_run:
        return asyncio.run(_dry(url, limit=args.limit, feature_version=archive.feature_version))
    return asyncio.run(_run(url, limit=args.limit, archive=archive))


async def _dry(database_url: str, *, limit: int, feature_version: str) -> int:
    engine = create_async_db_engine(database_url)
    factory = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with factory() as session:
            rows = list(
                (
                    await session.execute(
                        _SELECT, {"limit_n": limit, "feature_version": feature_version}
                    )
                ).mappings()
            )
        print(f"dry_run would rebuild {len(rows)} fully_enriched rows fv={feature_version}")
        return 0
    finally:
        await engine.dispose()


async def _run(database_url: str, *, limit: int, archive: ArchiveSettings) -> int:
    engine = create_async_db_engine(database_url)
    factory = async_sessionmaker(engine, expire_on_commit=False)
    rebuilt = 0
    try:
        async with factory() as session:
            rows = list(
                (
                    await session.execute(
                        _SELECT,
                        {
                            "limit_n": limit,
                            "feature_version": archive.feature_version,
                        },
                    )
                ).mappings()
            )
            if not rows:
                print("rebuilt=0 candidates=0")
                return 0
            for row in rows:
                mapping = dict(row)
                await session.execute(
                    _DELETE_ONE,
                    {
                        "observation_id": str(mapping["observation_id"]),
                        "trade_ts": mapping["trade_ts"],
                        "feature_version": archive.feature_version,
                    },
                )
                if await _reinsert_one(session, mapping, archive=archive):
                    rebuilt += 1
            await session.commit()
        print(
            f"rebuilt={rebuilt} candidates={len(rows)} "
            f"feature_version={archive.feature_version}"
        )
        return 0
    finally:
        await engine.dispose()


async def _reinsert_one(
    session: AsyncSession, row: Mapping[str, Any], *, archive: ArchiveSettings
) -> bool:
    trade = await session.get(
        TradeModel,
        {"trade_ts": row["trade_ts"], "observation_id": str(row["observation_id"])},
    )
    if trade is None or trade.receipt_status not in ("ok", "partial"):
        return False
    fp = compute_fill_fingerprint(
        transaction_hash=str(trade.transaction_hash or ""),
        token_id=str(trade.token_id or ""),
        fingerprint_version=archive.fingerprint_version,
        log_index=trade.log_index,
        price=trade.price,
        size_shares=trade.size_shares,
    )
    if fp.strength != "strong":
        return False
    core = await build_core_producer_result(session, trade)
    payload = merge_core_payload(
        {"strength": fp.strength},
        core_values=core.values,
        core_status=core.status,
        field_status=core.field_status,
    )
    repo = FeaturingEnrichmentRepository(session)
    inserted = await repo.insert_fully_enriched_features(
        observation_id=trade.observation_id,
        trade_ts=trade.trade_ts,
        feature_version=archive.feature_version,
        enrichment_budget_version=archive.enrichment_budget_version,
        fingerprint_version=fp.fingerprint_version,
        payload=payload,
        materialized_at=datetime.now(UTC),
    )
    return inserted is not None


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database-url", default="")
    parser.add_argument("--limit", type=int, default=5000)
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--expect-feature-version", default="b.v20")
    parser.add_argument("--i-am-using-disposable-db", action="store_true")
    return parser


def _fail(message: str) -> int:
    print(message, file=sys.stderr)
    return 2


if __name__ == "__main__":
    if "--database-url" not in sys.argv and os.environ.get("DATABASE_URL"):
        sys.argv.extend(["--database-url", os.environ["DATABASE_URL"]])
    raise SystemExit(main())
