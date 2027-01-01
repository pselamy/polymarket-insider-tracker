"""Gamma volume refresh on its own cadence, decoupled from the CLOB crawl.

Contract: ``specs/004-truthful-detection-contract/data-model.md`` section 1.4 and research R02a.
Run the volume-ranked window on the legacy cadence. The resumable keyset crawl uses the
pause between ranked refreshes, and stores its checkpoint after each successful page.
"""

import asyncio
import logging
from datetime import UTC, datetime

from polymarket_insider_tracker.ingestor.gamma_client import (
    KEYSET_REFRESH_PAGE_BUDGET,
    Clock,
    GammaClient,
    GammaCrawl,
    GammaMarketStats,
    PageWriter,
    utc_now,
)
from polymarket_insider_tracker.ingestor.volume_store import (
    RepeatedCursorError,
    VolumePageWriteError,
    VolumeStore,
    crawl_outcome,
)
from polymarket_insider_tracker.redaction import redact_exception_message

logger = logging.getLogger(__name__)

DEFAULT_GAMMA_REFRESH_INTERVAL_SECONDS = 180
RECURRING_CURSOR_RESET_THRESHOLD = 2


def _earliest_stamp(stats: dict[str, GammaMarketStats]) -> datetime | None:
    stamps = [row.acquired_at for row in stats.values() if row.acquired_at is not None]
    return min(stamps) if stamps else None


def _unranked_rows(
    stats: dict[str, GammaMarketStats], ranked_ids: set[str]
) -> dict[str, GammaMarketStats]:
    return {key: row for key, row in stats.items() if key not in ranked_ids}


def _initial_pass_start(
    cursor: str | None,
    current: datetime | None,
    stats: dict[str, GammaMarketStats],
    clock: Clock,
) -> datetime | None:
    if cursor is not None or current is not None:
        return current
    return _earliest_stamp(stats) or clock()


def _cursor_stall_error(count: int, reason: str | None) -> str:
    detail = reason or "unusable cursor"
    return f"gamma keyset pagination stalled after {count} consecutive cursor resets ({detail})"


class GammaVolumeRefresh:
    """Periodically crawls Gamma and stores one volume record per returned market."""

    def __init__(
        self,
        gamma: GammaClient,
        store: VolumeStore,
        *,
        interval_seconds: float = DEFAULT_GAMMA_REFRESH_INTERVAL_SECONDS,
        clock: Clock = utc_now,
    ) -> None:
        self._gamma = gamma
        self._store = store
        self._interval = interval_seconds
        self._clock = clock
        self._task: asyncio.Task[None] | None = None
        self._refresh_lock = asyncio.Lock()
        self._next_ranked_at: float | None = None
        self._ranked_error: str | None = None
        self._keyset_error: str | None = None
        self._consecutive_cursor_resets = 0
        self._cursor_reset_reason: str | None = None

    @property
    def last_error(self) -> str | None:
        """The latest refresh failure or recurring keyset cursor stall."""
        if self._ranked_error is None:
            return self._keyset_error
        if self._keyset_error is None:
            return self._ranked_error
        return f"{self._ranked_error}. {self._keyset_error}"

    def _record_ranked_failure(self, exc: Exception) -> None:
        self._ranked_error = f"gamma ranked refresh failed: {redact_exception_message(exc)}"
        logger.warning("%s", self._ranked_error)

    def _record_keyset_failure(self, exc: Exception) -> None:
        self._keyset_error = f"gamma keyset refresh failed: {redact_exception_message(exc)}"
        logger.warning("%s", self._keyset_error)

    def _apply_cursor_reset_state(self, count: int, reason: str | None) -> None:
        self._consecutive_cursor_resets = count
        self._cursor_reset_reason = reason
        if count >= RECURRING_CURSOR_RESET_THRESHOLD:
            self._keyset_error = _cursor_stall_error(count, reason)

    async def _sync_cursor_resets(self) -> None:
        state = await self._store.read_cursor_resets()
        if state.count > self._consecutive_cursor_resets:
            self._apply_cursor_reset_state(state.count, state.reason)
        if self._consecutive_cursor_resets > 0:
            await self._store.write_cursor_resets(
                self._consecutive_cursor_resets,
                self._cursor_reset_reason or "unusable cursor",
            )

    async def _record_cursor_reset(self, reason: str) -> None:
        count = self._consecutive_cursor_resets + 1
        self._apply_cursor_reset_state(count, reason)
        logger.warning(
            "gamma keyset cursor reset (%d consecutive): %s",
            count,
            reason,
        )
        await self._store.write_cursor_resets(count, reason)

    async def _record_keyset_progress(self, crawl: GammaCrawl | None) -> None:
        if crawl is not None and not crawl.truncated:
            self._consecutive_cursor_resets = 0
            self._cursor_reset_reason = None
            self._keyset_error = None
            await self._store.clear_cursor_resets()

    async def _run_crawl(self, cursor: str | None, write_page: PageWriter) -> GammaCrawl | None:
        try:
            return await self._gamma.crawl_active_markets(
                after_cursor=cursor,
                write_page=write_page,
                page_budget=KEYSET_REFRESH_PAGE_BUDGET,
            )
        except VolumePageWriteError:
            raise
        except RepeatedCursorError as exc:
            now = self._clock().astimezone(UTC)
            return GammaCrawl(
                {},
                0,
                1,
                True,
                now,
                now,
                restart_required=True,
                restart_reason=str(exc),
            )
        except Exception as e:
            logger.warning(
                "gamma stats fetch failed (continuing without volume): %s",
                redact_exception_message(e),
            )
            return None

    async def _crawl(
        self,
        cursor: str | None,
        ranked_ids: set[str],
        pass_started_at: datetime | None,
        seen_hashes: set[str],
    ) -> tuple[GammaCrawl | None, datetime | None]:
        started_at = pass_started_at

        async def write_keyset_page(
            stats: dict[str, GammaMarketStats], next_cursor: str | None
        ) -> None:
            nonlocal started_at
            started_at = _initial_pass_start(cursor, started_at, stats, self._clock)
            await self._store.write_page(
                _unranked_rows(stats, ranked_ids),
                next_cursor,
                pass_started_at=started_at,
                seen_hashes=seen_hashes,
            )

        crawl = await self._run_crawl(cursor, write_keyset_page)
        return crawl, started_at

    async def refresh_once(self) -> None:
        """Refresh the ranked window first, then resume keyset in the interval before the next."""
        async with self._refresh_lock:
            ranked_ids = await self._refresh_ranked()
            self._next_ranked_at = asyncio.get_running_loop().time() + self._interval
            await self._refresh_keyset_before_next_ranked(ranked_ids)

    async def _refresh_ranked(self) -> set[str]:
        try:
            ranked = await self._gamma.get_ranked_market_stats()
            ranked_ids = await self._store.write_observations(ranked)
        except Exception as exc:
            self._record_ranked_failure(exc)
            return set()
        ranked_error = self._gamma.last_ranked_error
        if ranked_error is not None:
            self._record_ranked_failure(ranked_error)
            return ranked_ids
        self._ranked_error = None
        return ranked_ids

    async def _refresh_keyset_before_next_ranked(self, ranked_ids: set[str]) -> None:
        deadline = self._next_ranked_at if self._interval > 0 else None
        keyset_timeout = asyncio.timeout_at(deadline)
        try:
            async with keyset_timeout:
                await self._refresh_keyset(ranked_ids)
        except Exception as exc:
            if isinstance(exc, TimeoutError) and keyset_timeout.expired():
                logger.info("gamma keyset refresh paused for ranked refresh")
                return
            self._record_keyset_failure(exc)

    async def _handle_cursor_restart(self, crawl: GammaCrawl | None) -> None:
        if crawl is None or not crawl.restart_required:
            return
        await self._store.clear_cursor()
        await self._record_cursor_reset(crawl.restart_reason or "unusable cursor")

    async def _refresh_keyset(self, ranked_ids: set[str]) -> None:
        try:
            await self._sync_cursor_resets()
            cursor, pass_state, cleared = await self._store.read_checkpoint()
            if cleared:
                await self._record_cursor_reset("malformed cursor checkpoint")
            crawl, started_at = await self._crawl(
                cursor, ranked_ids, pass_state.started_at, set(pass_state.seen_hashes)
            )
            await self._handle_cursor_restart(crawl)
            await self._record_keyset_progress(crawl)
        except Exception as e:
            logger.warning("gamma volume store failed: %s", redact_exception_message(e))
            return
        finished = crawl.finished if crawl is not None else self._clock()
        await self._record_outcome(crawl, finished, started_at, cursor is not None)

    async def _record_outcome(
        self,
        crawl: GammaCrawl | None,
        finished: datetime,
        pass_started_at: datetime | None,
        resumed: bool,
    ) -> None:
        try:
            await self._store.write_crawl_status(
                crawl, finished, pass_started_at=pass_started_at, resumed=resumed
            )
        except Exception as e:
            logger.warning("gamma volume store failed: %s", redact_exception_message(e))
            return
        markets = len(crawl.stats) if crawl is not None else 0
        logger.info("gamma volume refresh: %s, %d markets read", crawl_outcome(crawl), markets)

    async def _loop(self) -> None:
        loop = asyncio.get_running_loop()
        while True:
            deadline = self._next_ranked_at
            delay = self._interval if deadline is None else max(0.0, deadline - loop.time())
            await asyncio.sleep(delay)
            await self.refresh_once()

    def start(self) -> None:
        """Start the periodic refresh; the caller has already run the first one."""
        self._task = asyncio.create_task(self._loop())

    async def stop(self) -> None:
        if self._task is None:
            return
        task, self._task = self._task, None
        task.cancel()
        await asyncio.wait({task})
        if not task.cancelled():
            task.result()
