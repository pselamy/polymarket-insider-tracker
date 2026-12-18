#!/usr/bin/env python3
"""Re-queue featured enrichment for stub pending funding/hydrate arms.

Resets trade funding/hydrate statuses to ``not_attempted`` and enqueues ``retry``
work so enrichment can upgrade stubs with Data API / Transfer runners.

Requires ``--i-am-using-disposable-db``. Not part of verify.py / CI.
"""

from __future__ import annotations

import argparse
import asyncio
import os
import sys
from collections.abc import Sequence
from datetime import UTC, datetime

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from polymarket_insider_tracker.config import ArchiveSettings, get_settings
from polymarket_insider_tracker.storage.database import create_async_db_engine
from polymarket_insider_tracker.storage.repos import FeaturingEnrichmentRepository

_SELECT = text("""
    SELECT observation_id, trade_ts
    FROM trades
    WHERE featuring_reason = 'eligible'
      AND (
        funding_lookup_status IN ('pending', 'not_attempted')
        OR wallet_hydrate_status IN ('pending', 'not_attempted')
      )
    ORDER BY trade_ts DESC
    LIMIT :limit_n
    """)

_SELECT_ONE_PER_WALLET = text("""
    SELECT DISTINCT ON (proxy_wallet) observation_id, trade_ts
    FROM trades
    WHERE featuring_reason = 'eligible'
      AND (
        funding_lookup_status IN ('pending', 'not_attempted')
        OR wallet_hydrate_status IN ('pending', 'not_attempted')
      )
    ORDER BY proxy_wallet, trade_ts DESC
    LIMIT :limit_n
    """)

# Latest wallet/funding payload missing frozen schema markers (final 010 refresh).
_SELECT_STALE_ARMS_ONE_PER_WALLET = text("""
    SELECT DISTINCT ON (t.proxy_wallet) t.observation_id, t.trade_ts
    FROM trades t
    LEFT JOIN LATERAL (
      SELECT payload AS hydrate_payload
      FROM wallets w
      WHERE w.proxy_wallet = t.proxy_wallet
      ORDER BY w.known_at DESC
      LIMIT 1
    ) w ON TRUE
    LEFT JOIN LATERAL (
      SELECT payload AS funding_payload
      FROM proxy_funding f
      WHERE f.proxy_wallet = t.proxy_wallet
      ORDER BY f.known_at DESC
      LIMIT 1
    ) f ON TRUE
    WHERE t.featuring_reason = 'eligible'
      AND (
        w.hydrate_payload IS NULL
        OR NOT (
          (w.hydrate_payload ? 'resolved_bets')
          AND (w.hydrate_payload ? 'first_trade_ts')
          AND (w.hydrate_payload ? 'market_count')
          AND (w.hydrate_payload ->> 'closed_sort') = 'timestamp_asc'
        )
        OR f.funding_payload IS NULL
        OR (f.funding_payload ->> 'writer_schema') IS DISTINCT FROM 'transfer_logs_v3'
      )
    ORDER BY t.proxy_wallet, t.trade_ts DESC
    LIMIT :limit_n
    """)

# Wallets whose latest dims would be blocked from reuse when runners are available.
# Priority: hit+null first-trade (S-027), then protocol funders (S-028), then truncated partial.
_SELECT_UPGRADEABLE_ARMS_ONE_PER_WALLET = text("""
    SELECT observation_id, trade_ts FROM (
      SELECT DISTINCT ON (t.proxy_wallet)
        t.observation_id,
        t.trade_ts,
        CASE
          WHEN w.wallet_hydrate_status = 'hit' AND w.lifetime_is_first_trade IS NULL
            THEN 0
          WHEN f.funding_payload IS NOT NULL
            AND (f.funding_payload ->> 'writer_schema') IS DISTINCT FROM 'transfer_logs_v3'
            AND (
              lower(coalesce(f.funding_payload ->> 'first_funder', '')) IN (
                '0x4d97dcd97ec945f40cf65f87097ace5ea0476045',
                '0x4bfb41d5b3570defd03c39a9a4d8de6bd8b8982e',
                '0xc5d563a36ae78145c45a50134d48a1215220f80a',
                '0xd91e80cf2e7be2e162c6513ced06f1dd0da35296',
                '0xc417fd8e9661c0d2120b64a04bb3278c17e99db1'
              )
              OR lower(coalesce(f.funding_payload ->> 'last_funder', '')) IN (
                '0x4d97dcd97ec945f40cf65f87097ace5ea0476045',
                '0x4bfb41d5b3570defd03c39a9a4d8de6bd8b8982e',
                '0xc5d563a36ae78145c45a50134d48a1215220f80a',
                '0xd91e80cf2e7be2e162c6513ced06f1dd0da35296',
                '0xc417fd8e9661c0d2120b64a04bb3278c17e99db1'
              )
            ) THEN 1
          ELSE 2
        END AS upgrade_priority
      FROM trades t
      LEFT JOIN LATERAL (
        SELECT
          w.wallet_hydrate_status,
          w.lifetime_is_first_trade,
          w.payload AS hydrate_payload
        FROM wallets w
        WHERE w.proxy_wallet = t.proxy_wallet
        ORDER BY w.known_at DESC
        LIMIT 1
      ) w ON TRUE
      LEFT JOIN LATERAL (
        SELECT f.funding_lookup_status, f.payload AS funding_payload
        FROM proxy_funding f
        WHERE f.proxy_wallet = t.proxy_wallet
        ORDER BY f.known_at DESC
        LIMIT 1
      ) f ON TRUE
      WHERE t.featuring_reason = 'eligible'
        AND (
          (w.wallet_hydrate_status = 'hit' AND w.lifetime_is_first_trade IS NULL)
          OR (
            w.wallet_hydrate_status = 'partial'
            AND (w.hydrate_payload ->> 'truncated') = 'true'
          )
          OR (
            f.funding_payload IS NOT NULL
            AND (f.funding_payload ->> 'writer_schema') IS DISTINCT FROM 'transfer_logs_v3'
            AND (
              lower(coalesce(f.funding_payload ->> 'first_funder', '')) IN (
                '0x4d97dcd97ec945f40cf65f87097ace5ea0476045',
                '0x4bfb41d5b3570defd03c39a9a4d8de6bd8b8982e',
                '0xc5d563a36ae78145c45a50134d48a1215220f80a',
                '0xd91e80cf2e7be2e162c6513ced06f1dd0da35296',
                '0xc417fd8e9661c0d2120b64a04bb3278c17e99db1'
              )
              OR lower(coalesce(f.funding_payload ->> 'last_funder', '')) IN (
                '0x4d97dcd97ec945f40cf65f87097ace5ea0476045',
                '0x4bfb41d5b3570defd03c39a9a4d8de6bd8b8982e',
                '0xc5d563a36ae78145c45a50134d48a1215220f80a',
                '0xd91e80cf2e7be2e162c6513ced06f1dd0da35296',
                '0xc417fd8e9661c0d2120b64a04bb3278c17e99db1'
              )
            )
          )
          OR (
            f.funding_lookup_status = 'partial'
            AND (
              (f.funding_payload ->> 'truncated') = 'true'
              OR (f.funding_payload ->> 'pruned') = 'true'
            )
          )
        )
      ORDER BY t.proxy_wallet, t.trade_ts DESC
    ) ranked
    ORDER BY upgrade_priority, trade_ts DESC
    LIMIT :limit_n
    """)

_RESET = text("""
    UPDATE trades
    SET funding_lookup_status = 'not_attempted',
        wallet_hydrate_status = 'not_attempted'
    WHERE observation_id = :observation_id
      AND trade_ts = :trade_ts
    """)

# Scratch honesty drain: terminal/running retry rows block enqueue_work uniqueness.
_REOPEN_RETRY = text("""
    UPDATE enrichment_work_items
    SET status = 'pending',
        started_at = NULL,
        finished_at = NULL,
        last_error = NULL,
        enqueued_at = :enqueued_at
    WHERE observation_id = :observation_id
      AND trade_ts = :trade_ts
      AND enrichment_budget_version = :budget
      AND trigger = 'retry'
      AND status IN ('completed', 'abandoned', 'running')
    """)


def main(argv: Sequence[str] | None = None) -> int:
    args = _parser().parse_args(list(argv) if argv is not None else None)
    if not args.i_am_using_disposable_db:
        return _fail("refusing: pass --i-am-using-disposable-db after confirming scratch Postgres")
    url = args.database_url or os.environ.get("DATABASE_URL", "")
    if not url:
        return _fail("DATABASE_URL / --database-url required")
    return asyncio.run(
        _run(
            url,
            limit=args.limit,
            dry_run=args.dry_run,
            process_limit=args.process_limit,
            one_per_wallet=args.one_per_wallet,
            refresh_stale_hydrate=args.refresh_stale_hydrate,
            refresh_upgradeable_arms=args.refresh_upgradeable_arms,
        )
    )


async def _run(
    database_url: str,
    *,
    limit: int,
    dry_run: bool,
    process_limit: int,
    one_per_wallet: bool,
    refresh_stale_hydrate: bool,
    refresh_upgradeable_arms: bool,
) -> int:
    engine = create_async_db_engine(database_url)
    factory = async_sessionmaker(engine, expire_on_commit=False)
    archive = ArchiveSettings()
    select_sql = _select_sql(
        one_per_wallet=one_per_wallet,
        refresh_stale_hydrate=refresh_stale_hydrate,
        refresh_upgradeable_arms=refresh_upgradeable_arms,
    )
    try:
        async with factory() as session:
            rows = list((await session.execute(select_sql, {"limit_n": limit})).mappings())
            print(
                f"candidates={len(rows)} dry_run={dry_run} "
                f"one_per_wallet={one_per_wallet} "
                f"refresh_stale_hydrate={refresh_stale_hydrate} "
                f"refresh_upgradeable_arms={refresh_upgradeable_arms}"
            )
            if dry_run:
                return 0
            enqueued = 0
            if rows:
                enqueued = await _requeue(session, rows, archive=archive)
                await session.commit()
            print(f"requeued={enqueued}")
        if process_limit > 0:
            processed = await _drain(engine, limit=process_limit)
            print(f"processed={processed}")
        return 0
    finally:
        await engine.dispose()


async def _drain(engine: object, *, limit: int) -> int:
    from polymarket_insider_tracker.ingestor.archive.enrichment_arms import default_arm_runners
    from polymarket_insider_tracker.ingestor.archive.funding_transfer import (
        build_transfer_funding_runner,
    )
    from polymarket_insider_tracker.ingestor.archive.receipt_decode import (
        build_http_receipt_fetcher,
    )
    from polymarket_insider_tracker.ingestor.archive.wallet_hydrate_fetch import (
        build_http_hydrate_fetcher,
    )

    settings = get_settings()
    rpc = str(settings.polygon.rpc_url)
    runners = default_arm_runners()
    fetchers = {
        "fetch_receipt": build_http_receipt_fetcher(rpc),
        "fetch_hydrate_json": build_http_hydrate_fetcher(),
        "fetch_funding": build_transfer_funding_runner(rpc),
    }
    factory = async_sessionmaker(engine, expire_on_commit=False)  # type: ignore[arg-type]
    archive = ArchiveSettings()
    processed = 0
    for _ in range(limit):
        done = await _drain_one(factory, archive=archive, runners=runners, fetchers=fetchers)
        if not done:
            break
        processed += 1
    return processed


async def _drain_one(
    factory: async_sessionmaker[AsyncSession],
    *,
    archive: ArchiveSettings,
    runners: dict[str, object],
    fetchers: dict[str, object],
) -> bool:
    from polymarket_insider_tracker.ingestor.archive.enrichment import enrich_work_item

    async with factory() as session:
        repo = FeaturingEnrichmentRepository(session)
        work = await repo.claim_next_pending(now=datetime.now(UTC))
        if work is None:
            return False
        result = await enrich_work_item(
            session,
            work,
            archive=archive,
            runners=runners,  # type: ignore[arg-type]
            fetch_receipt=fetchers["fetch_receipt"],  # type: ignore[arg-type]
            fetch_hydrate_json=fetchers["fetch_hydrate_json"],  # type: ignore[arg-type]
            fetch_funding=fetchers["fetch_funding"],  # type: ignore[arg-type]
        )
        finished = datetime.now(UTC)
        if result.trade_missing:
            await repo.abandon_work(work.work_id, finished_at=finished, last_error="trade_missing")
        else:
            await repo.complete_work(work.work_id, finished_at=finished)
            await _sync_sibling_arm_statuses(session, work.observation_id, work.trade_ts)
        await session.commit()
        print(
            f"processed obs={work.observation_id} "
            f"funding={result.statuses.get('funding')} "
            f"hydrate={result.statuses.get('hydrate')}"
        )
        return True


_SYNC_SIBLING_ARMS = text("""
    UPDATE trades t
    SET
      wallet_hydrate_status = coalesce(w.wallet_hydrate_status, t.wallet_hydrate_status),
      funding_lookup_status = coalesce(f.funding_lookup_status, t.funding_lookup_status)
    FROM trades subject
    LEFT JOIN LATERAL (
      SELECT wallet_hydrate_status
      FROM wallets
      WHERE proxy_wallet = subject.proxy_wallet
      ORDER BY known_at DESC
      LIMIT 1
    ) w ON TRUE
    LEFT JOIN LATERAL (
      SELECT funding_lookup_status
      FROM proxy_funding
      WHERE proxy_wallet = subject.proxy_wallet
      ORDER BY known_at DESC
      LIMIT 1
    ) f ON TRUE
    WHERE subject.observation_id = :observation_id
      AND subject.trade_ts = :trade_ts
      AND t.proxy_wallet = subject.proxy_wallet
      AND t.featuring_reason = 'eligible'
    """)


async def _sync_sibling_arm_statuses(
    session: AsyncSession, observation_id: str, trade_ts: object
) -> None:
    """Copy latest dim arm statuses onto all eligible legs for the same proxy."""
    await session.execute(
        _SYNC_SIBLING_ARMS,
        {"observation_id": observation_id, "trade_ts": trade_ts},
    )


async def _requeue(
    session: AsyncSession, rows: Sequence[object], *, archive: ArchiveSettings
) -> int:
    repo = FeaturingEnrichmentRepository(session)
    count = 0
    now = datetime.now(UTC)
    budget = archive.enrichment_budget_version
    for row in rows:
        mapping = dict(row)  # type: ignore[arg-type]
        obs = str(mapping["observation_id"])
        trade_ts = mapping["trade_ts"]
        await session.execute(
            _RESET,
            {"observation_id": obs, "trade_ts": trade_ts},
        )
        created = await repo.enqueue_rematerialize(
            observation_id=obs,
            trade_ts=trade_ts,
            enrichment_budget_version=budget,
            enqueued_at=now,
        )
        if created is not None:
            count += 1
            continue
        reopened = await session.execute(
            _REOPEN_RETRY,
            {
                "observation_id": obs,
                "trade_ts": trade_ts,
                "budget": budget,
                "enqueued_at": now,
            },
        )
        if reopened.rowcount:
            count += 1
    await session.flush()
    return count


def _select_sql(
    *,
    one_per_wallet: bool,
    refresh_stale_hydrate: bool,
    refresh_upgradeable_arms: bool,
):
    if refresh_upgradeable_arms:
        return _SELECT_UPGRADEABLE_ARMS_ONE_PER_WALLET
    if refresh_stale_hydrate:
        return _SELECT_STALE_ARMS_ONE_PER_WALLET
    if one_per_wallet:
        return _SELECT_ONE_PER_WALLET
    return _SELECT


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--i-am-using-disposable-db", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--database-url", default=os.environ.get("DATABASE_URL"))
    parser.add_argument("--limit", type=int, default=500)
    parser.add_argument(
        "--process-limit",
        type=int,
        default=0,
        help="After requeue, drain this many enrichment work items with live hydrate/funding runners",
    )
    parser.add_argument(
        "--one-per-wallet",
        action="store_true",
        help="Prefer one pending trade per proxy_wallet so Transfer/Data API runs once, then siblings reuse",
    )
    parser.add_argument(
        "--refresh-stale-hydrate",
        action="store_true",
        help=(
            "Final refresh: one trade per wallet with stale hydrate "
            "(missing closed_sort=timestamp_asc keys) or funding (writer_schema!=transfer_logs_v3)"
        ),
    )
    parser.add_argument(
        "--refresh-upgradeable-arms",
        action="store_true",
        help=(
            "One trade per wallet whose latest dim would block reuse: hit+null first-trade, "
            "truncated hydrate partial, protocol funders, or truncated/pruned funding partial"
        ),
    )
    return parser


def _fail(message: str) -> int:
    print(f"error: {message}", file=sys.stderr)
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
