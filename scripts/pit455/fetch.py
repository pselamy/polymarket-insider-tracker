"""Opt-in, capped recording for issue #455. The replay itself never imports this command."""

from __future__ import annotations

import asyncio
import fcntl
import re
import sqlite3
from collections.abc import Awaitable, Callable, Generator, Iterable
from contextlib import closing, contextmanager
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path

import httpx
from absl import flags

from polymarket_insider_tracker.ingestor.v2_page import V2SourceError
from scripts.pit455 import cli
from scripts.pit455.cli import Study
from scripts.pit455.pages import Query, Walk, candidate_wallets, study_trades

TRADES = "https://data-api.polymarket.com/v2/trades"
MAX_ATTEMPTS = 300
WALLET_PAGE_LIMIT = 3
PACE_SECONDS = 2
DEADLINE_SECONDS = 15


class Scope(StrEnum):
    PARTICIPANTS = "participants"
    VOLUME = "volume"
    WALLETS = "wallets"


class CaptureStopped(RuntimeError):
    """The last saved page can be resumed under an approved cap."""


@contextmanager
def _ledger(folder: Path) -> Generator[sqlite3.Connection]:
    path = folder.resolve()
    if any((parent / ".git").exists() for parent in (path, *path.parents)):
        raise ValueError("use a capture folder outside Git worktrees")
    path.mkdir(mode=0o700, parents=True, exist_ok=True)
    with (path / "capture.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with closing(sqlite3.connect(path / "requests.sqlite3")) as db:
            db.execute("CREATE TABLE IF NOT EXISTS attempts (id INTEGER PRIMARY KEY)")
            yield db


def _attempts(db: sqlite3.Connection) -> int:
    count: int = db.execute("SELECT COUNT(*) FROM attempts").fetchone()[0]
    return count


@dataclass(frozen=True)
class Recorder:
    db: sqlite3.Connection
    cap: int
    client: httpx.AsyncClient
    pause: Callable[[float], Awaitable[None]]

    async def page(self, params: dict[str, str]) -> object:
        if _attempts(self.db) >= self.cap:
            raise CaptureStopped("cumulative request cap exhausted")
        await self.pause(PACE_SECONDS)
        with self.db:
            self.db.execute("INSERT INTO attempts DEFAULT VALUES")
        try:
            async with asyncio.timeout(DEADLINE_SECONDS):
                response = await self.client.get(TRADES, params=params)
                response.raise_for_status()
                return response.json()
        except httpx.HTTPStatusError as exc:
            raise _status_failure(exc.response) from None
        except (httpx.RequestError, TimeoutError, ValueError) as exc:
            raise CaptureStopped(f"page request failed: {type(exc).__name__}") from None

    async def capture(self, walk: Walk, page_limit: int | None) -> None:
        while not walk.complete and (page_limit is None or walk.page_count < page_limit):
            walk.save(await self.page(walk.query.params(walk.cursor)))


def _status_failure(response: httpx.Response) -> CaptureStopped:
    retry = response.headers.get("Retry-After", "")
    wait = f". Retry after {retry} seconds." if re.fullmatch(r"[0-9]{1,9}", retry) else ""
    return CaptureStopped(f"provider returned HTTP {response.status_code}{wait}")


def _queries(job: Study, scope: Scope) -> Iterable[tuple[Query, int | None]]:
    if scope is not Scope.WALLETS:
        yield Query("condition", job.condition, taker_only=scope is Scope.VOLUME), None
        return
    market = Walk(job.folder, Query("condition", job.condition)).load()
    if not market.complete:
        raise ValueError("complete the participant walk before collecting its wallet histories")
    for address in candidate_wallets(study_trades(market, job.start, job.end)):
        yield Query("user", address, end=job.end - 1), WALLET_PAGE_LIMIT


async def collect(
    job: Study,
    scope: Scope,
    cap: int,
    *,
    transport: httpx.AsyncBaseTransport | None = None,
    pause: Callable[[float], Awaitable[None]] = asyncio.sleep,
) -> int:
    if not 1 <= cap <= MAX_ATTEMPTS:
        raise ValueError("supply an approved --cap from 1 to 300")
    with _ledger(job.folder) as db:
        async with httpx.AsyncClient(
            timeout=DEADLINE_SECONDS, follow_redirects=False, trust_env=False, transport=transport
        ) as client:
            recorder = Recorder(db, cap, client, pause)
            for query, limit in _queries(job, scope):
                await recorder.capture(Walk(job.folder, query).load(), limit)
            return _attempts(db)


def _fetch(job: Study, cap: int | None, scope: Scope | None) -> None:
    if cap is None or scope is None:
        raise ValueError("supply --cap and --scope to enable collection")
    try:
        used = asyncio.run(collect(job, scope, cap))
    except (OSError, sqlite3.Error) as exc:
        raise ValueError(f"could not write capture: {type(exc).__name__}") from None
    except (CaptureStopped, V2SourceError) as exc:
        raise ValueError(str(exc)) from None
    print(f"Cumulative request attempts: {used}")


def main() -> None:
    cap = flags.DEFINE_integer(
        "cap", None, "Approved cumulative request cap.", lower_bound=1, upper_bound=MAX_ATTEMPTS
    )
    scope = flags.DEFINE_enum_class(
        "scope", None, Scope, "Capture scope (participants, volume, or wallets)."
    )
    settings = cli.StudyFlags.define()
    flags.adopt_module_key_flags(cli)
    cli.run(settings, lambda job: _fetch(job, cap.value, scope.value))


if __name__ == "__main__":
    main()
