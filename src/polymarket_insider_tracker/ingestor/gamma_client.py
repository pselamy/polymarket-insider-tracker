"""Gamma API client for Polymarket market volume / liquidity data.

The CLOB API does not expose 24h volume or liquidity. The public Gamma API
(https://gamma-api.polymarket.com) does, with no auth required. This module
fetches the volume/liquidity snapshot keyed by condition_id so the
size_anomaly detector can do real ratio math instead of falling back to
the niche-base 0.2 confidence floor.
"""

from __future__ import annotations

import asyncio
import logging
import warnings
from collections.abc import Awaitable, Callable, Sequence
from contextlib import nullcontext
from dataclasses import dataclass
from datetime import UTC, datetime

import httpx

from polymarket_insider_tracker.ingestor.volume_observation import (
    GAMMA_SOURCE,
    JsonValue,
    VolumeObservation,
)
from polymarket_insider_tracker.redaction import redact_exception_message

logger = logging.getLogger(__name__)

DEFAULT_HOST = "https://gamma-api.polymarket.com"
DEFAULT_TIMEOUT_SECONDS = 15.0
DEFAULT_PAGE_LIMIT = 100  # Published maximum for /markets/keyset.
DEFAULT_MAX_PAGES = 50
DEFAULT_PAGE_CONCURRENCY = 5
RANKED_MAX_OFFSET = 2000  # Last offset accepted by the legacy listing (#443).
RANKED_PAGE_COUNT = RANKED_MAX_OFFSET // DEFAULT_PAGE_LIMIT + 1
KEYSET_REFRESH_PAGE_BUDGET = DEFAULT_MAX_PAGES - RANKED_PAGE_COUNT
MARKETS_PATH = "/markets"
MARKETS_KEYSET_PATH = "/markets/keyset"
DEFAULT_MAX_RETRIES = 3
DEFAULT_RETRY_BASE_DELAY_SECONDS = 1.0


Clock = Callable[[], datetime]


def utc_now() -> datetime:
    return datetime.now(UTC)


@dataclass(frozen=True)
class GammaMarketStats:
    """The 24h volume observation of a single market from gamma-api.

    ``acquired_at`` is the instant the page body carrying this market was received;
    ``volume24hr_present`` / ``volume24hr_raw`` are the key's presence and its decoded JSON value
    exactly as received (data-model section 1.1). No lossy decimal is derived here: the volume
    state classifier is the only reader of the value.
    """

    condition_id: str
    acquired_at: datetime | None = None
    volume24hr_present: bool = False
    volume24hr_raw: JsonValue = None
    daily_volume_source: str | None = None

    def volume_observation(self) -> VolumeObservation:
        """The acquisition facts of this market's volume, ready for the volume record."""
        stamp = self.acquired_at.astimezone(UTC).isoformat() if self.acquired_at else None
        return VolumeObservation(
            self.volume24hr_present, self.volume24hr_raw, stamp, self.daily_volume_source
        )


PageWriter = Callable[[dict[str, GammaMarketStats], str | None], Awaitable[None]]


@dataclass(frozen=True)
class _GammaPage:
    items: list[JsonValue]
    acquired_at: datetime
    next_cursor: str | None


@dataclass(frozen=True)
class _RankedPageOutcome:
    page: _GammaPage | None = None
    error: GammaClientError | None = None


def _settled_ranked_outcomes(
    outcomes: Sequence[_RankedPageOutcome | BaseException],
) -> list[_RankedPageOutcome]:
    settled: list[_RankedPageOutcome] = []
    for outcome in outcomes:
        if isinstance(outcome, BaseException):
            raise outcome
        settled.append(outcome)
    return settled


def _first_ranked_error(outcomes: Sequence[_RankedPageOutcome]) -> GammaClientError | None:
    return next((outcome.error for outcome in outcomes if outcome.error is not None), None)


def _collect_ranked_outcomes(
    outcomes: Sequence[_RankedPageOutcome],
) -> tuple[dict[str, GammaMarketStats], GammaClientError | None]:
    results: dict[str, GammaMarketStats] = {}
    for outcome in outcomes:
        if outcome.page is not None:
            _accept_page(outcome.page, results)
    return results, _first_ranked_error(outcomes)


@dataclass(frozen=True)
class GammaCrawl:
    """Result of one crawl: per-market stats plus what the crawl could and could not see."""

    stats: dict[str, GammaMarketStats]
    pages_ok: int
    pages_failed: int
    truncated: bool
    started: datetime
    finished: datetime
    restart_required: bool = False
    restart_reason: str | None = None


_UNSTAMPED = datetime.min.replace(tzinfo=UTC)


def _parse_market(
    raw: dict[str, JsonValue], acquired_at: datetime | None = None
) -> GammaMarketStats | None:
    cid = raw.get("conditionId")
    if not cid or not isinstance(cid, str):
        return None
    return GammaMarketStats(
        condition_id=cid,
        acquired_at=acquired_at,
        volume24hr_present="volume24hr" in raw,
        volume24hr_raw=raw.get("volume24hr"),
        daily_volume_source=GAMMA_SOURCE,
    )


class GammaClientError(Exception):
    """Raised when gamma-api returns an unrecoverable error."""


class _GammaCursorError(GammaClientError):
    """The listing cannot continue with its current cursor."""


def _raise_on_client_error(exc: Exception) -> None:
    if not isinstance(exc, httpx.HTTPStatusError):
        return
    status = exc.response.status_code
    if status in (400, 422):
        raise _GammaCursorError(f"gamma markets query rejected (HTTP {status})") from exc
    if 400 <= status < 500 and status != 429:
        raise GammaClientError(f"gamma markets query failed (HTTP {status})") from exc


def _next_cursor(payload: dict[str, JsonValue]) -> str | None:
    if "next_cursor" not in payload:
        return None
    cursor = payload["next_cursor"]
    if cursor is None or cursor == "":
        raise _GammaCursorError("gamma listing returned a null or empty next_cursor")
    if not isinstance(cursor, str):
        raise GammaClientError("Unexpected gamma next_cursor value")
    return cursor


def _try_parse_item(raw: JsonValue, acquired_at: datetime | None) -> GammaMarketStats | None:
    if isinstance(raw, dict):
        return _parse_market(raw, acquired_at)
    return None


def _stamp_of(stats: GammaMarketStats) -> datetime:
    """Receipt stamp for ordering; an unstamped market sorts before every stamped one."""
    return stats.acquired_at or _UNSTAMPED


def _supersedes(new: GammaMarketStats, kept: GammaMarketStats | None) -> bool:
    """Duplicate-id rule: the later ``acquired_at`` wins; a tie keeps the lower page index."""
    return kept is None or _stamp_of(new) > _stamp_of(kept)


def _accept_page(
    page: _GammaPage, results: dict[str, GammaMarketStats]
) -> dict[str, GammaMarketStats]:
    observations: dict[str, GammaMarketStats] = {}
    for raw in page.items:
        parsed = _try_parse_item(raw, page.acquired_at)
        if parsed is None:
            continue
        kept = results.get(parsed.condition_id)
        if _supersedes(parsed, kept):
            results[parsed.condition_id] = parsed
            observations[parsed.condition_id] = parsed
    return observations


class GammaClient:
    """Read the legacy volume-ranked window and bounded keyset pages from Gamma.

    An injected HTTP client must have a base URL and remains owned by the caller.
    Only the ranked listing uses concurrent page requests.
    """

    def __init__(
        self,
        *,
        host: str = DEFAULT_HOST,
        timeout_seconds: float = DEFAULT_TIMEOUT_SECONDS,
        page_limit: int = DEFAULT_PAGE_LIMIT,
        max_pages: int = DEFAULT_MAX_PAGES,
        page_concurrency: int = DEFAULT_PAGE_CONCURRENCY,
        max_retries: int = DEFAULT_MAX_RETRIES,
        retry_base_delay_seconds: float = DEFAULT_RETRY_BASE_DELAY_SECONDS,
        clock: Clock = utc_now,
        http_client: httpx.AsyncClient | None = None,
    ) -> None:
        if page_concurrency != DEFAULT_PAGE_CONCURRENCY:
            warnings.warn("Gamma keyset pagination is sequential", DeprecationWarning, stacklevel=2)
        self._host = host.rstrip("/")
        self._timeout = timeout_seconds
        self._page_limit = min(page_limit, DEFAULT_PAGE_LIMIT)
        self._max_pages = max_pages
        self._page_concurrency = min(page_concurrency, DEFAULT_PAGE_CONCURRENCY)
        self._max_retries = max_retries
        self._retry_base = retry_base_delay_seconds
        self._clock = clock
        self._http_client = http_client
        self._last_ranked_error: GammaClientError | None = None

    @property
    def last_ranked_error(self) -> GammaClientError | None:
        """The first ordinary error from the latest ranked-listing read, if any."""
        return self._last_ranked_error

    async def _fetch_page_payload(
        self, client: httpx.AsyncClient, path: str, params: dict[str, str | int]
    ) -> _GammaPage:
        resp = await client.get(path, params=params)
        acquired_at = self._clock().astimezone(UTC)
        resp.raise_for_status()
        payload: JsonValue = resp.json()
        if path == MARKETS_PATH:
            return self._ranked_payload(payload, acquired_at)
        return self._keyset_payload(payload, acquired_at)

    @staticmethod
    def _ranked_payload(payload: JsonValue, acquired_at: datetime) -> _GammaPage:
        if not isinstance(payload, list):
            raise GammaClientError("Unexpected gamma ranked markets response shape")
        return _GammaPage(payload, acquired_at, None)

    @staticmethod
    def _keyset_payload(payload: JsonValue, acquired_at: datetime) -> _GammaPage:
        markets = payload.get("markets") if isinstance(payload, dict) else None
        if not isinstance(payload, dict) or not isinstance(markets, list):
            raise GammaClientError("Unexpected gamma markets page response shape")
        return _GammaPage(markets, acquired_at, _next_cursor(payload))

    @staticmethod
    async def _retry_sleep(attempt: int, max_retries: int, delay: float) -> float:
        if attempt < max_retries - 1:
            await asyncio.sleep(delay)
            return delay * 2
        return delay

    async def _get_with_retry(
        self, client: httpx.AsyncClient, path: str, params: dict[str, str | int]
    ) -> _GammaPage:
        delay = self._retry_base
        for attempt in range(self._max_retries):
            try:
                return await self._fetch_page_payload(client, path, params)
            except (httpx.HTTPError, ValueError) as exc:
                _raise_on_client_error(exc)
                logger.warning(
                    "gamma markets attempt %d/%d failed: %s",
                    attempt + 1,
                    self._max_retries,
                    type(exc).__name__,
                )
                delay = await self._retry_sleep(attempt, self._max_retries, delay)
        raise GammaClientError(f"gamma markets failed after {self._max_retries} attempts")

    async def _fetch_page(
        self, client: httpx.AsyncClient, cursor: str | None, seen: set[str | None]
    ) -> _GammaPage:
        params: dict[str, str | int] = {"limit": self._page_limit, "closed": "false"}
        if cursor is not None:
            params["after_cursor"] = cursor
        page = await self._get_with_retry(client, MARKETS_KEYSET_PATH, params)
        if page.next_cursor is not None and page.next_cursor in seen:
            raise _GammaCursorError("gamma listing returned a repeated cursor")
        return page

    def _failed_crawl(
        self,
        results: dict[str, GammaMarketStats],
        pages_ok: int,
        started: datetime,
        cursor: str | None,
        exc: GammaClientError,
    ) -> GammaCrawl:
        logger.debug("gamma stop at page %d: %s", pages_ok, exc)
        restart = isinstance(exc, _GammaCursorError) and cursor is not None
        return GammaCrawl(
            results,
            pages_ok,
            1,
            True,
            started,
            self._clock().astimezone(UTC),
            restart_required=restart,
            restart_reason=str(exc) if restart else None,
        )

    async def _walk(
        self,
        client: httpx.AsyncClient,
        cursor: str | None,
        write_page: PageWriter | None,
        started: datetime,
        page_budget: int,
    ) -> GammaCrawl:
        results: dict[str, GammaMarketStats] = {}
        seen = {cursor}
        for index in range(page_budget):
            try:
                page = await self._fetch_page(client, cursor, seen)
            except GammaClientError as exc:
                return self._failed_crawl(results, index, started, cursor, exc)
            observations = _accept_page(page, results)
            await self._publish_page(write_page, observations, page.next_cursor)
            cursor = page.next_cursor
            if cursor is None:
                return GammaCrawl(
                    results, index + 1, 0, False, started, self._clock().astimezone(UTC)
                )
            seen.add(cursor)
        return GammaCrawl(results, page_budget, 0, True, started, self._clock().astimezone(UTC))

    @staticmethod
    async def _publish_page(
        write_page: PageWriter | None,
        observations: dict[str, GammaMarketStats],
        cursor: str | None,
    ) -> None:
        if write_page is not None:
            await write_page(observations, cursor)

    def _client_context(self) -> nullcontext[httpx.AsyncClient] | httpx.AsyncClient:
        if self._http_client is not None:
            return nullcontext(self._http_client)
        return httpx.AsyncClient(
            base_url=self._host,
            timeout=self._timeout,
            headers={"User-Agent": "polymarket-insider-tracker/0.1"},
        )

    async def _fetch_ranked_page(
        self, client: httpx.AsyncClient, offset: int, slots: asyncio.Semaphore, stop: asyncio.Event
    ) -> _RankedPageOutcome:
        params: dict[str, str | int] = {
            "limit": DEFAULT_PAGE_LIMIT,
            "offset": offset,
            "active": "true",
            "closed": "false",
            "order": "volume24hr",
            "ascending": "false",
        }
        async with slots:
            if stop.is_set():
                return _RankedPageOutcome()
            try:
                return _RankedPageOutcome(
                    page=await self._get_with_retry(client, MARKETS_PATH, params)
                )
            except GammaClientError as exc:
                logger.warning(
                    "gamma ranked listing stopped at offset %d: %s",
                    offset,
                    redact_exception_message(exc),
                )
                stop.set()
                return _RankedPageOutcome(error=exc)

    async def get_ranked_market_stats(self) -> dict[str, GammaMarketStats]:
        """Read the same volume-ranked active window as the legacy refresh."""
        self._last_ranked_error = None
        slots = asyncio.Semaphore(self._page_concurrency)
        stop = asyncio.Event()
        async with self._client_context() as client:
            outcomes = await asyncio.gather(
                *(
                    self._fetch_ranked_page(client, index * DEFAULT_PAGE_LIMIT, slots, stop)
                    for index in range(RANKED_PAGE_COUNT)
                ),
                return_exceptions=True,
            )
        # All ranked requests must settle before the refresher opens the keyset read.
        settled = _settled_ranked_outcomes(outcomes)
        results, self._last_ranked_error = _collect_ranked_outcomes(settled)
        return results

    async def crawl_active_markets(
        self,
        *,
        after_cursor: str | None = None,
        write_page: PageWriter | None = None,
        page_budget: int | None = None,
    ) -> GammaCrawl:
        """Walk up to the configured page limit, optionally reduced by the caller."""
        started = self._clock().astimezone(UTC)
        budget = self._max_pages if page_budget is None else min(page_budget, self._max_pages)
        async with self._client_context() as client:
            return await self._walk(client, after_cursor, write_page, started, budget)

    async def get_active_market_stats(self) -> dict[str, GammaMarketStats]:
        """Fetch the available market statistics within one crawl's page budget."""
        return (await self.crawl_active_markets()).stats
