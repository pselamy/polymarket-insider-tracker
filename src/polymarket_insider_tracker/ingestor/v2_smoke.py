"""Fetch a single Data API v2 page for the live-safe smoke check."""

from __future__ import annotations

import asyncio
import hashlib
import random
import time
from collections.abc import Callable

import httpx

from polymarket_insider_tracker.ingestor._cycle_cutoff import CycleCutoff
from polymarket_insider_tracker.ingestor._http_attempt import (
    AttemptResponse,
    AttemptTerminalError,
    AttemptTransientError,
    HttpAttempts,
    RequestAttempt,
    redacted_url,
)
from polymarket_insider_tracker.ingestor._retry import MAX_RETRIES, RandomSource, RetryPolicy
from polymarket_insider_tracker.ingestor.source_types import (
    Clock,
    ResponseHeaders,
    Sleeper,
    TradesPage,
    TradesRequest,
    TradesSourceError,
    TradesTerminalError,
    TradesTransientError,
    start_for,
)
from polymarket_insider_tracker.ingestor.trade_row_v2 import translate_v2_row
from polymarket_insider_tracker.ingestor.v2_page import (
    V2_PAGE_LIMIT,
    V2PageRequest,
    V2SourceError,
    parse_v2_page,
)

__all__ = ["V2SmokeSource", "make_smoke_source"]


class _V2WindowRequest(TradesRequest):
    """The cycle window whose ``params`` are the documented v2 first-page parameters."""

    def params(self) -> dict[str, str]:
        return V2PageRequest(taker_only=self.taker_only, start=self.start, end=self.end).params()


class V2SmokeSource:
    """Fetch one documented v2 page for the smoke check."""

    def __init__(
        self,
        client: httpx.AsyncClient,
        *,
        url: str,
        coverage: str,
        clock: Clock = time.time,
        sleeper: Sleeper = asyncio.sleep,
        random_source: RandomSource = random.random,
        max_retries: int = MAX_RETRIES,
        on_attempt: Callable[[RequestAttempt], None] | None = None,
    ) -> None:
        self._url = url
        self._taker_only = coverage == "taker-only"
        self._clock = clock
        self._sleeper = sleeper
        self._retry = RetryPolicy(max_retries=max_retries, random_source=random_source)
        self._cutoff = CycleCutoff(clock, sleeper)
        self._http = HttpAttempts(client, url=url, clock=clock, on_attempt=on_attempt)

    @property
    def last_request_end(self) -> int | None:
        return self._cutoff.last

    def restore_last_end(self, end: int | None) -> None:
        """Continue the strictly increasing ``end`` sequence from a durable checkpoint."""
        self._cutoff.restore(end)

    @property
    def attempts(self) -> tuple[RequestAttempt, ...]:
        return self._http.attempts

    def requests_in_window(self, now: float | None = None) -> int:
        """Attempts made within the last ``BUDGET_WINDOW_SECONDS``."""
        return self._http.requests_in_window(now)

    async def _fetch(self, request: _V2WindowRequest) -> TradesPage:
        for attempt in range(self._retry.max_retries):
            outcome = await self._attempt(request, attempt)
            if isinstance(outcome, TradesPage):
                return outcome
            retry_after = outcome.retry_after_seconds
            await self._sleeper(self._retry.delay_seconds(attempt, retry_after_seconds=retry_after))
        final = await self._attempt(request, self._retry.max_retries)
        if isinstance(final, TradesPage):
            return final
        raise self._exhausted(final)

    def _exhausted(self, error: TradesTransientError) -> TradesSourceError:
        if error.kind == "unparseable":
            return TradesTerminalError(
                f"incompatible-schema: unparseable body from {redacted_url(self._url)}",
                status=error.status,
                reason="incompatible-schema",
            )
        return error

    async def _attempt(
        self, request: _V2WindowRequest, attempt: int
    ) -> TradesPage | TradesTransientError:
        try:
            result = await self._http.attempt(self._url, request.params(), index=attempt)
            return self._parse_success(result, request)
        except AttemptTransientError as exc:
            return self._to_transient(exc)
        except AttemptTerminalError as exc:
            raise self._to_terminal(exc) from None

    def _to_transient(self, error: AttemptTransientError) -> TradesTransientError:
        return TradesTransientError(
            str(error),
            status=error.status,
            kind=error.kind,
            retry_after_seconds=error.retry_after_seconds,
        )

    def _to_terminal(self, error: AttemptTerminalError) -> TradesTerminalError:
        return TradesTerminalError(str(error), status=error.status, reason=error.reason)

    def _success_page(
        self, result: AttemptResponse, request: TradesRequest, rows: tuple[object, ...]
    ) -> TradesPage:
        """Assemble the successful smoke page and its provenance."""
        return TradesPage(
            request=request,
            rows=rows,
            received_at=self._clock(),
            attempts=result.index + 1,
            http_status=200,
            body_sha256=hashlib.sha256(result.response.content).hexdigest(),
            headers=ResponseHeaders(
                cache_control=result.response.headers.get("cache-control"),
                cf_cache_status=result.response.headers.get("cf-cache-status"),
                age=result.response.headers.get("age"),
            ),
        )

    async def fetch_primary(
        self, *, boundary_time: int | None, horizon_seconds: int, proof: object | None = None
    ) -> TradesPage:
        """One documented v2 first page; ``proof`` keeps one call signature across both paths."""
        _ = proof
        end = await self._cutoff.next()
        return await self._fetch(
            _V2WindowRequest(
                offset=0,
                taker_only=self._taker_only,
                start=start_for(boundary_time, horizon_seconds),
                end=end,
            )
        )

    def _parse_success(self, result: AttemptResponse, request: TradesRequest) -> TradesPage:
        body = self._http.decode(
            self._url, result.response, started=result.started, index=result.index
        )
        v2_request = V2PageRequest(
            taker_only=request.taker_only, start=request.start, end=request.end
        )
        try:
            page = parse_v2_page(v2_request, body, received_at=self._clock())
        except V2SourceError as exc:
            self._http.record(result.started, result.index, "terminal", 200)
            raise TradesTerminalError(
                f"incompatible-schema: {exc} from {redacted_url(self._url)}",
                status=200,
                reason="incompatible-schema",
            ) from None
        self._http.record(result.started, result.index, "success", 200)
        rows = tuple(translate_v2_row(row) for row in page.rows)
        return self._success_page(result, request, rows)


def make_smoke_source(
    client: httpx.AsyncClient,
    *,
    url: str,
    coverage: str,
    clock: Clock = time.time,
    sleeper: Sleeper = asyncio.sleep,
    random_source: RandomSource = random.random,
    max_retries: int = MAX_RETRIES,
) -> tuple[V2SmokeSource, int]:
    """Construct the Data API v2 smoke client and page limit for any accepted HTTP(S) URL."""
    return (
        V2SmokeSource(
            client,
            url=url,
            coverage=coverage,
            clock=clock,
            sleeper=sleeper,
            random_source=random_source,
            max_retries=max_retries,
        ),
        V2_PAGE_LIMIT,
    )
