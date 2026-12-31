"""Market metadata synchronizer with Redis caching.

This module provides a background sync service that keeps market metadata
up-to-date in Redis, with cache-first lookups for fast access.
"""

import asyncio
import contextlib
import json
import logging
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum

from redis.asyncio import Redis

from polymarket_insider_tracker.alerter._redis_port import scan_page
from polymarket_insider_tracker.redaction import redact_exception_message

from .clob_client import ClobClient
from .gamma_client import GammaClient
from .gamma_volume_refresh import DEFAULT_GAMMA_REFRESH_INTERVAL_SECONDS, GammaVolumeRefresh
from .models import Market, MarketMetadata
from .volume_store import VolumeStore

logger = logging.getLogger(__name__)


# Default configuration
DEFAULT_SYNC_INTERVAL_SECONDS = 300  # 5 minutes
DEFAULT_CACHE_TTL_SECONDS = 600  # 10 minutes
DEFAULT_REDIS_KEY_PREFIX = "polymarket:market:"


class SyncState(StrEnum):
    """State of the metadata synchronizer."""

    STOPPED = "stopped"
    STARTING = "starting"
    SYNCING = "syncing"
    IDLE = "idle"
    STOPPING = "stopping"
    ERROR = "error"


@dataclass
class SyncStats:
    """Statistics for the metadata sync process."""

    total_syncs: int = 0
    successful_syncs: int = 0
    failed_syncs: int = 0
    markets_cached: int = 0
    last_sync_time: datetime | None = None
    last_sync_duration_seconds: float = 0.0
    last_error: str | None = None


# Type aliases for callbacks
StateCallback = Callable[[SyncState], None]
SyncCallback = Callable[[SyncStats], None]


class MetadataSyncError(Exception):
    """Base exception for metadata sync errors."""

    pass


class MarketMetadataSync:
    """Background service that syncs market metadata to Redis.

    This service:
    - Caches each CLOB listing page as it arrives and resumes interrupted listings
    - Refreshes the cache every sync_interval_seconds (default: 5 minutes)
    - Stores market metadata in Redis with TTL-based expiration
    - Provides cache-first lookups via get_market()

    Example:
        ```python
        redis = Redis.from_url("redis://localhost:6379")
        clob = ClobClient()

        sync = MarketMetadataSync(redis=redis, clob_client=clob)
        await sync.start()

        # Get market metadata (cache-first)
        metadata = await sync.get_market("0x1234...")

        await sync.stop()
        ```
    """

    def __init__(
        self,
        redis: Redis,
        clob_client: ClobClient,
        *,
        gamma_client: GammaClient | None = None,
        sync_interval_seconds: int = DEFAULT_SYNC_INTERVAL_SECONDS,
        cache_ttl_seconds: int = DEFAULT_CACHE_TTL_SECONDS,
        key_prefix: str = DEFAULT_REDIS_KEY_PREFIX,
        gamma_refresh_interval_seconds: float = DEFAULT_GAMMA_REFRESH_INTERVAL_SECONDS,
        on_state_change: StateCallback | None = None,
        on_sync_complete: SyncCallback | None = None,
    ) -> None:
        """Initialize the metadata sync service.

        Args:
            redis: Redis async client for caching.
            clob_client: CLOB API client for fetching markets.
            gamma_client: Optional gamma-api client for volume/liquidity
                enrichment. Defaults to a fresh GammaClient() instance.
            sync_interval_seconds: Interval between syncs (default: 300 / 5 min).
            cache_ttl_seconds: TTL for cached entries (default: 600 / 10 min).
            key_prefix: Redis key prefix for market data.
            gamma_refresh_interval_seconds: Interval of the Gamma volume refresh, which runs
                independently of the CLOB sync (default: 180).
            on_state_change: Callback for state changes.
            on_sync_complete: Callback after each sync completes.
        """
        self._redis = redis
        self._clob = clob_client
        self._volumes = VolumeStore(redis)
        self._gamma_refresh = GammaVolumeRefresh(
            gamma_client or GammaClient(),
            self._volumes,
            interval_seconds=gamma_refresh_interval_seconds,
        )
        self._sync_interval = sync_interval_seconds
        self._cache_ttl = cache_ttl_seconds
        self._key_prefix = key_prefix
        self._cursor_key = f"metadata-sync:{key_prefix}:listing-cursor"
        self._on_state_change = on_state_change
        self._on_sync_complete = on_sync_complete

        self._state = SyncState.STOPPED
        self._stats = SyncStats()
        self._sync_task: asyncio.Task[None] | None = None
        self._stop_event = asyncio.Event()
        self._crawl_lock = asyncio.Lock()

    @property
    def state(self) -> SyncState:
        """Current sync state."""
        return self._state

    @property
    def sync_interval_seconds(self) -> int:
        """Seconds between background syncs."""
        return self._sync_interval

    @property
    def cache_ttl_seconds(self) -> int:
        """Time-to-live of every cached market entry, in seconds."""
        return self._cache_ttl

    @property
    def key_prefix(self) -> str:
        """Redis key prefix under which market metadata is cached."""
        return self._key_prefix

    @property
    def stats(self) -> SyncStats:
        """Current sync statistics."""
        return self._stats

    @property
    def health_error(self) -> str | None:
        """Report current CLOB and Gamma refresh failures to the health monitor."""
        gamma_error = self._gamma_refresh.last_error
        if self._stats.last_error is None:
            return gamma_error
        metadata_error = f"Market metadata sync: {self._stats.last_error}"
        return f"{metadata_error}. {gamma_error}" if gamma_error is not None else metadata_error

    def _set_state(self, new_state: SyncState) -> None:
        """Update state and notify callback."""
        old_state = self._state
        self._state = new_state
        if self._on_state_change and old_state != new_state:
            try:
                self._on_state_change(new_state)
            except Exception as e:
                logger.warning("State change callback failed: %s", redact_exception_message(e))

    async def start(self) -> None:
        """Start the background sync service.

        This will:
        1. Attempt a listing from the last saved cursor
        2. Start a background task to refresh or resume, even after an initial failure
        """
        if self._state != SyncState.STOPPED:
            logger.warning(f"Cannot start sync: already in state {self._state}")
            return

        self._set_state(SyncState.STARTING)
        self._stop_event.clear()

        # Perform initial sync
        try:
            await self._initial_sync()
        except Exception as e:
            logger.error("Initial sync failed: %s", redact_exception_message(e))
            self._set_state(SyncState.ERROR)
            self._stats.last_error = redact_exception_message(e)
            self._start_background_refresh()
            raise MetadataSyncError(
                f"Failed to start: initial sync failed: {redact_exception_message(e)}"
            ) from e

        self._start_background_refresh()
        logger.info("Market metadata sync started")

    def _start_background_refresh(self) -> None:
        self._sync_task = asyncio.create_task(self._sync_loop())
        self._gamma_refresh.start()

    async def _initial_sync(self) -> None:
        """Sync the CLOB markets while the first Gamma refresh runs beside it."""
        refresh = asyncio.create_task(self._gamma_refresh.refresh_once())
        try:
            await self._sync_all_markets()
        except BaseException:
            refresh.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await refresh
            raise
        await refresh

    async def stop(self) -> None:
        """Stop the background sync service."""
        if self._state == SyncState.STOPPED:
            return

        self._set_state(SyncState.STOPPING)
        self._stop_event.set()
        await self._gamma_refresh.stop()

        if self._sync_task:
            self._sync_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._sync_task
            self._sync_task = None

        self._set_state(SyncState.STOPPED)
        logger.info("Market metadata sync stopped")

    async def _sync_loop_step(self) -> bool:
        """Wait for next sync interval or stop event. Returns False if loop should terminate."""
        try:
            await asyncio.wait_for(
                self._stop_event.wait(),
                timeout=self._sync_interval,
            )
            return False
        except TimeoutError:
            pass

        if self._stop_event.is_set():
            return False

        await self._sync_all_markets()
        return True

    async def _run_sync_cycle(self) -> bool:
        try:
            return await self._sync_loop_step()
        except asyncio.CancelledError:
            return False
        except Exception:
            # The crawl recorded its failure. The next interval resumes from Redis.
            return True

    async def _sync_loop(self) -> None:
        """Background loop that periodically syncs markets."""
        while not self._stop_event.is_set():
            if not await self._run_sync_cycle():
                break

    async def _cache_markets_batch(self, markets: list[Market]) -> int:
        cached_count = 0
        for market in markets:
            try:
                await self._cache_market(MarketMetadata.from_market(market))
                cached_count += 1
            except Exception as e:
                logger.warning(
                    "Failed to cache market %s: %s",
                    market.condition_id,
                    redact_exception_message(e),
                )
        return cached_count

    def _record_sync_success(self, start_time: datetime) -> None:
        end_time = datetime.now(UTC)
        self._stats.successful_syncs += 1
        self._stats.last_sync_time = end_time
        self._stats.last_sync_duration_seconds = (end_time - start_time).total_seconds()
        self._stats.last_error = None
        self._set_state(SyncState.IDLE)
        logger.info(
            "Synced %d markets in %.2fs",
            self._stats.markets_cached,
            self._stats.last_sync_duration_seconds,
        )
        if self._on_sync_complete:
            try:
                self._on_sync_complete(self._stats)
            except Exception as e:
                logger.warning("Sync complete callback failed: %s", redact_exception_message(e))

    def _record_sync_failure(self, exc: Exception) -> None:
        self._stats.failed_syncs += 1
        self._stats.last_error = redact_exception_message(exc)
        self._set_state(SyncState.ERROR)
        logger.error("Market sync failed: %s", redact_exception_message(exc))

    async def _sync_all_markets(self) -> None:
        """Complete a listing or keep the last cursor for the next attempt."""
        async with self._crawl_lock:
            self._set_state(SyncState.SYNCING)
            start_time = datetime.now(UTC)
            self._stats.total_syncs += 1
            try:
                await self._cache_listing()
                self._record_sync_success(start_time)
            except Exception as e:
                self._record_sync_failure(e)
                raise

    async def _read_cursor(self) -> str | None:
        saved = await self._redis.get(self._cursor_key)
        return saved.decode() if isinstance(saved, bytes) else saved

    async def _cache_listing(self) -> None:
        cursor = await self._read_cursor()
        if cursor is None:
            self._stats.markets_cached = 0
        seen = {cursor}
        while True:
            markets, next_cursor = await asyncio.to_thread(self._clob.get_markets_page, cursor)
            cached = await self._cache_markets_batch(markets)
            self._stats.markets_cached += cached
            if await self._checkpoint_page(cursor, next_cursor, seen, cached == len(markets)):
                return
            cursor = next_cursor

    async def _finish_listing(self, current_cursor: str | None, page_complete: bool) -> bool:
        if not page_complete and current_cursor is not None:
            raise MetadataSyncError("CLOB listing page write incomplete")
        await self._redis.delete(self._cursor_key)
        return True

    async def _checkpoint_page(
        self,
        current_cursor: str | None,
        next_cursor: str | None,
        seen: set[str | None],
        page_complete: bool,
    ) -> bool:
        if next_cursor is None or ClobClient.is_terminal_cursor(next_cursor):
            return await self._finish_listing(current_cursor, page_complete)
        if next_cursor in seen:
            await self._redis.delete(self._cursor_key)
            raise MetadataSyncError("CLOB listing returned a repeated cursor")
        if not page_complete:
            raise MetadataSyncError("CLOB listing page write incomplete")
        await self._redis.setex(self._cursor_key, self._cache_ttl, next_cursor)
        seen.add(next_cursor)
        return False

    async def _cache_market(self, metadata: MarketMetadata) -> None:
        """Cache a single market metadata in Redis.

        Args:
            metadata: The market metadata to cache.
        """
        key = f"{self._key_prefix}{metadata.condition_id}"
        value = json.dumps(metadata.to_dict())
        await self._redis.setex(key, self._cache_ttl, value)

    async def _cache_market_if_absent(self, metadata: MarketMetadata) -> None:
        """Cache a CLOB-only record without replacing one a concurrent sync just wrote."""
        key = f"{self._key_prefix}{metadata.condition_id}"
        await self._redis.set(key, json.dumps(metadata.to_dict()), ex=self._cache_ttl, nx=True)

    async def get_cached_market(self, condition_id: str) -> MarketMetadata | None:
        """Return cached metadata only; never fetch, so ingestion is never held by the API."""
        cached = await self._redis.get(f"{self._key_prefix}{condition_id}")
        if not cached:
            return None
        try:
            return await self._volumes.merge(MarketMetadata.from_dict(json.loads(cached)))
        except (ValueError, KeyError) as e:
            logger.warning(
                "Failed to parse cached market %s: %s",
                condition_id,
                redact_exception_message(e),
            )
            return None

    async def get_market(self, condition_id: str) -> MarketMetadata | None:
        """Get market metadata with cache-first lookup.

        This first checks Redis cache. If not found or expired,
        it fetches from the CLOB API and caches the result.

        Args:
            condition_id: The market condition ID.

        Returns:
            MarketMetadata if found, None otherwise.
        """
        # Try cache first
        key = f"{self._key_prefix}{condition_id}"
        cached = await self._redis.get(key)

        if cached:
            try:
                return await self._volumes.merge(MarketMetadata.from_dict(json.loads(cached)))
            except (ValueError, KeyError) as e:
                logger.warning(
                    "Failed to parse cached market %s: %s",
                    condition_id,
                    redact_exception_message(e),
                )

        # Cache miss - fetch from API
        try:
            market = await asyncio.to_thread(self._clob.get_market, condition_id)
            if market:
                metadata = MarketMetadata.from_market(market)
                await self._cache_market_if_absent(metadata)
                return await self._volumes.merge(metadata, no_record_reason="clob_miss_path")
        except Exception as e:
            logger.warning(
                "Failed to fetch market %s: %s", condition_id, redact_exception_message(e)
            )

        return None

    async def _parse_matching_market(
        self, key: bytes | str, category: str
    ) -> MarketMetadata | None:
        cached = await self._redis.get(key)
        if not cached:
            return None
        try:
            data = json.loads(cached)
            if data.get("category") == category:
                return await self._volumes.merge(MarketMetadata.from_dict(data))
        except (ValueError, KeyError):
            pass
        return None

    async def _collect_page_markets(
        self, keys: list[bytes | str], category: str
    ) -> list[MarketMetadata]:
        page_results: list[MarketMetadata] = []
        for key in keys:
            market = await self._parse_matching_market(key, category)
            if market is not None:
                page_results.append(market)
        return page_results

    async def get_markets_by_category(self, category: str) -> list[MarketMetadata]:
        """Get all cached markets of a specific category.

        Note: This scans all cached markets. For large datasets,
        consider using a Redis set or secondary index.

        Args:
            category: The category to filter by.

        Returns:
            List of matching MarketMetadata.
        """
        results: list[MarketMetadata] = []
        pattern = f"{self._key_prefix}*"

        cursor = 0
        while True:
            cursor, keys = await scan_page(self._redis, cursor, pattern, 100)
            page_results = await self._collect_page_markets(keys, category)
            results.extend(page_results)
            if cursor == 0:
                break

        return results

    async def invalidate_market(self, condition_id: str) -> bool:
        """Invalidate (delete) a cached market.

        Args:
            condition_id: The market condition ID to invalidate.

        Returns:
            True if the key was deleted, False if it didn't exist.
        """
        key = f"{self._key_prefix}{condition_id}"
        deleted = await self._redis.delete(key)
        return int(deleted) > 0

    async def force_sync(self) -> None:
        """Force an immediate sync of all markets.

        This can be called to refresh the cache outside of the
        normal sync interval.
        """
        await self._sync_all_markets()
