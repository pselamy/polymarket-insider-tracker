"""Opt-in, capped recording for issue #455. Replay never imports this command."""

from __future__ import annotations

import asyncio
import json
import sqlite3
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from math import ceil
from time import time

import httpx
from absl import flags

from polymarket_insider_tracker.endpoints import OFFICIAL_V2_TRADES_URL
from polymarket_insider_tracker.ingestor._http_attempt import parse_retry_after
from polymarket_insider_tracker.ingestor.v2_page import V2SourceError
from scripts.pit455 import cli
from scripts.pit455.budget import CaptureStopped, Ledger, Mode, ledger
from scripts.pit455.cli import Study
from scripts.pit455.pages import Query, Walk, study_trades, wallet_anchors, wallet_query
from scripts.pit455.protocol import (
    CONTROL_COUNT,
    DEADLINE_SECONDS,
    MAX_ATTEMPTS,
    PACE_SECONDS,
    WALLET_PAGE_LIMIT,
    Seal,
    load_merged_seal,
)

PLANNING_PAGES_PER_MARKET_WALK = 5
PLANNING_HISTORIES = 50
PLANNING_PAGES_PER_HISTORY = 1.2


class Scope(StrEnum):
    PARTICIPANTS = "participants"
    VOLUME = "volume"
    WALLETS = "wallets"


@dataclass(frozen=True)
class Recorder:
    budget: Ledger
    ceiling: int
    client: httpx.AsyncClient
    pause: Callable[[float], Awaitable[None]]

    async def page(self, params: dict[str, str]) -> object:
        await self.pause(PACE_SECONDS)
        self.budget.charge(self.ceiling)
        self.client.cookies.clear()
        try:
            async with asyncio.timeout(DEADLINE_SECONDS):
                response = await self.client.get(OFFICIAL_V2_TRADES_URL, params=params)
                response.raise_for_status()
                return response.json()
        except httpx.HTTPStatusError as exc:
            self._status_failure(exc.response)
            raise CaptureStopped(f"provider returned HTTP {exc.response.status_code}") from None
        except (httpx.RequestError, TimeoutError, ValueError) as exc:
            raise CaptureStopped(f"page request failed: {type(exc).__name__}") from None

    def _status_failure(self, response: httpx.Response) -> None:
        now = time()
        delay = parse_retry_after(response.headers.get("Retry-After"), now=now)
        if delay > 0:
            self.budget.defer(now + delay)

    async def capture(self, walk: Walk, page_limit: int | None) -> None:
        while not walk.complete and (page_limit is None or walk.page_count < page_limit):
            walk.save(await self.page(walk.query.params(walk.cursor)))


def _queries(job: Study, scope: Scope) -> Iterable[tuple[Query, int | None]]:
    if scope is not Scope.WALLETS:
        yield Query("condition", job.condition, taker_only=scope is Scope.VOLUME), None
        return
    market = Walk(job.folder, Query("condition", job.condition)).load()
    if not market.complete:
        raise ValueError("complete the participant walk before collecting its wallet histories")
    anchors = wallet_anchors(study_trades(market, job.start, job.end))
    for address, anchor in sorted(anchors.items()):
        yield wallet_query(address, anchor), WALLET_PAGE_LIMIT


def _pilot_job(job: Study, seal: Seal, mode: Mode, scope: Scope) -> None:
    seal.authorize(job)
    if mode is Mode.PILOT and (
        scope is not Scope.PARTICIPANTS or job.condition != seal.target.condition
    ):
        raise ValueError("the pilot reads only the target participant walk")


def _estimate(job: Study, seal: Seal, used: int) -> dict[str, object]:
    walk = Walk(job.folder, Query("condition", seal.target.condition)).load()
    if not walk.page_count:
        raise CaptureStopped("the pilot has no usable page; stop for owner review")
    observed = walk.trades().values()
    rows = study_trades(walk, job.start, job.end)
    oldest = min((row.provider_timestamp for row in observed), default=None)
    pages = (
        walk.page_count
        if walk.complete
        else max(PLANNING_PAGES_PER_MARKET_WALK, walk.page_count + 1)
    )
    markets = 1 + CONTROL_COUNT
    projected_histories = ceil(len(wallet_anchors(rows)) * pages / walk.page_count * markets)
    histories = max(PLANNING_HISTORIES, projected_histories)
    return {
        "attempts_used": used,
        "attempts_left": MAX_ATTEMPTS - used,
        "target_participant_pages": walk.page_count,
        "target_participants_complete": walk.complete,
        "oldest_recorded_day_utc": (
            datetime.fromtimestamp(oldest, UTC).date().isoformat() if oldest is not None else None
        ),
        "pilot_distinct_study_accounts": len(wallet_anchors(rows)),
        "estimated_total_attempts": max(
            used, ceil(2 * markets * pages + histories * PLANNING_PAGES_PER_HISTORY)
        ),
    }


def estimate(job: Study, seal: Seal) -> dict[str, object]:
    seal.authorize(job)
    with ledger(job.folder, seal.fingerprint, Mode.ESTIMATE) as budget:
        return _estimate(job, seal, budget.used())


def _check_estimate(job: Study, seal: Seal, budget: Ledger) -> None:
    total = _estimate(job, seal, budget.used())["estimated_total_attempts"]
    if isinstance(total, int) and total > MAX_ATTEMPTS:
        raise CaptureStopped(f"estimate of {total} exceeds the approval; stop for owner review")


async def collect(
    job: Study,
    scope: Scope,
    cap: int,
    *,
    seal: Seal,
    mode: Mode,
    transport: httpx.AsyncBaseTransport | None = None,
    pause: Callable[[float], Awaitable[None]] = asyncio.sleep,
) -> int:
    _pilot_job(job, seal, mode, scope)
    if mode is Mode.ESTIMATE:
        raise ValueError("use the offline estimate command")
    with ledger(job.folder, seal.fingerprint, mode) as budget:
        ceiling = budget.ceiling(mode, cap)
        if mode is Mode.CONTINUE:
            _check_estimate(job, seal, budget)
        async with httpx.AsyncClient(
            timeout=DEADLINE_SECONDS, follow_redirects=False, trust_env=False, transport=transport
        ) as client:
            recorder = Recorder(budget, ceiling, client, pause)
            await _capture(job, scope, mode, cap, recorder)
        return budget.used()


async def _capture(job: Study, scope: Scope, mode: Mode, cap: int, recorder: Recorder) -> None:
    for query, limit in _queries(job, scope):
        if mode is Mode.PILOT:
            limit = cap
        await recorder.capture(Walk(job.folder, query).load(), limit)


def _execute(job: Study, cap: int | None, scope: Scope | None, mode: Mode | None) -> None:
    if mode is Mode.ESTIMATE:
        print(json.dumps(estimate(job, load_merged_seal())))
        return
    if cap is None or scope is None or mode is None:
        raise ValueError("supply --cap, --scope and --mode to enable collection")
    seal = load_merged_seal()
    used = asyncio.run(collect(job, scope, cap, seal=seal, mode=mode))
    print(json.dumps(estimate(job, seal) if mode is Mode.PILOT else {"attempts_used": used}))


def _run_fetch(job: Study, cap: int | None, scope: Scope | None, mode: Mode | None) -> None:
    try:
        _execute(job, cap, scope, mode)
    except (OSError, sqlite3.Error) as exc:
        raise ValueError(f"could not write capture: {type(exc).__name__}") from None
    except (CaptureStopped, V2SourceError) as exc:
        raise ValueError(str(exc)) from None


def main() -> None:
    cap = flags.DEFINE_integer(
        "cap",
        None,
        "Maximum additional attempts for this command.",
        lower_bound=1,
        upper_bound=MAX_ATTEMPTS,
    )
    scope = flags.DEFINE_enum_class(
        "scope", None, Scope, "Capture scope (participants, volume, or wallets)."
    )
    mode = flags.DEFINE_enum_class("mode", None, Mode, "Pilot, estimate, or continuation.")
    settings = cli.StudyFlags.define()
    flags.adopt_module_key_flags(cli)
    cli.run(settings, lambda job: _run_fetch(job, cap.value, scope.value, mode.value))


if __name__ == "__main__":
    main()
