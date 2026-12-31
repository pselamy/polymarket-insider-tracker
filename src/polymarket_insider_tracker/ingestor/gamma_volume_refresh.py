"""Gamma volume refresh on its own cadence, decoupled from the CLOB crawl.

Contract: ``specs/004-truthful-detection-contract/data-model.md`` section 1.4 and research R02a.
Run the volume-ranked window on the legacy cadence. The resumable keyset crawl uses the
pause between ranked refreshes, and stores its checkpoint after each successful page.
"""

import asyncio
import logging
from datetime import datetime

from polymarket_insider_tracker.ingestor.gamma_client import (
    KEYSET_REFRESH_PAGE_BUDGET,
    Clock,
    GammaClient,
    GammaCrawl,
    GammaMarketStats,
    utc_now,
)
from polymarket_insider_tracker.ingestor.volume_store import (
    VolumePageWriteError,
    VolumeStore,
    crawl_outcome,
)
from polymarket_insider_tracker.redaction import redact_exception_message

logger = logging.getLogger(__name__)

DEFAULT_GAMMA_REFRESH_INTERVAL_SECONDS = 180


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
        self._last_error: str | None = None

    @property
    def last_error(self) -> str | None:
        """The latest refresh failure, cleared when the ranked phase recovers."""
        return self._last_error

    def _record_failure(self, message: str, exc: Exception) -> None:
        self._last_error = f"{message}: {redact_exception_message(exc)}"
        logger.warning("%s", self._last_error)

    async def _crawl(self, cursor: str | None, ranked_ids: set[str]) -> GammaCrawl | None:
        async def write_keyset_page(
            stats: dict[str, GammaMarketStats], next_cursor: str | None
        ) -> None:
            unranked = {key: row for key, row in stats.items() if key not in ranked_ids}
            await self._store.write_page(unranked, next_cursor)

        try:
            return await self._gamma.crawl_active_markets(
                after_cursor=cursor,
                write_page=write_keyset_page,
                page_budget=KEYSET_REFRESH_PAGE_BUDGET,
            )
        except VolumePageWriteError:
            raise
        except Exception as e:
            logger.warning(
                "gamma stats fetch failed (continuing without volume): %s",
                redact_exception_message(e),
            )
            return None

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
            self._record_failure("gamma ranked refresh failed", exc)
            return set()
        ranked_error = self._gamma.last_ranked_error
        if ranked_error is not None:
            self._record_failure("gamma ranked refresh failed", ranked_error)
            return ranked_ids
        self._last_error = None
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
            self._record_failure("gamma keyset refresh failed", exc)

    async def _refresh_keyset(self, ranked_ids: set[str]) -> None:
        try:
            cursor = await self._store.read_cursor()
            crawl = await self._crawl(cursor, ranked_ids)
            if crawl is not None and crawl.restart_required:
                await self._store.clear_cursor()
        except Exception as e:
            logger.warning("gamma volume store failed: %s", redact_exception_message(e))
            return
        finished = crawl.finished if crawl is not None else self._clock()
        await self._record_outcome(crawl, finished)

    async def _record_outcome(self, crawl: GammaCrawl | None, finished: datetime) -> None:
        try:
            await self._store.write_crawl_status(crawl, finished)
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
