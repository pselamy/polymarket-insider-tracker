"""Wrapper around py-clob-client with rate limiting and retry logic."""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Callable
from dataclasses import dataclass
from functools import partial, wraps
from typing import TYPE_CHECKING, ParamSpec, TypeVar

from py_clob_client.client import ClobClient as BaseClobClient
from py_clob_client.clob_types import BookParams

from polymarket_insider_tracker.ingestor.models import Market, Orderbook
from polymarket_insider_tracker.redaction import redact_exception_message

if TYPE_CHECKING:
    from py_clob_client.client import SimplifiedMarketsResponse

logger = logging.getLogger(__name__)

P = ParamSpec("P")
T = TypeVar("T")

# Constants
DEFAULT_HOST = "https://clob.polymarket.com"
MAX_REQUESTS_PER_SECOND = 10

DEFAULT_MAX_RETRIES = 3
DEFAULT_RETRY_BASE_DELAY = 1.0


class RateLimiter:
    """Token bucket rate limiter for API requests."""

    def __init__(self, max_requests_per_second: float = MAX_REQUESTS_PER_SECOND) -> None:
        """Initialize the rate limiter.

        Args:
            max_requests_per_second: Maximum requests allowed per second.
        """
        self._min_interval = 1.0 / max_requests_per_second
        self._last_request_time: float = 0.0
        self._lock = asyncio.Lock()

    async def acquire(self) -> None:
        """Wait until a request slot is available."""
        async with self._lock:
            now = time.monotonic()
            elapsed = now - self._last_request_time
            if elapsed < self._min_interval:
                wait_time = self._min_interval - elapsed
                await asyncio.sleep(wait_time)
            self._last_request_time = time.monotonic()

    def acquire_sync(self) -> None:
        """Synchronous version of acquire for sync operations."""
        now = time.monotonic()
        elapsed = now - self._last_request_time
        if elapsed < self._min_interval:
            wait_time = self._min_interval - elapsed
            time.sleep(wait_time)
        self._last_request_time = time.monotonic()


class RetryError(Exception):
    """Raised when all retry attempts are exhausted."""

    def __init__(self, message: str, last_exception: Exception | None = None) -> None:
        super().__init__(message)
        self.last_exception = last_exception


def _sleep_backoff(
    attempt: int,
    max_retries: int,
    base_delay: float,
    error: Exception,
) -> None:
    delay = base_delay * (2**attempt)
    logger.warning(
        "Attempt %d/%d failed: %s. Retrying in %.1f seconds...",
        attempt + 1,
        max_retries + 1,
        redact_exception_message(error),
        delay,
    )
    time.sleep(delay)


@dataclass(frozen=True)
class _Raised:
    """A retryable failure of one attempt, as a value distinct from any result."""

    error: Exception


def _attempt_call(call: Callable[[], T], retry_on: tuple[type[Exception], ...]) -> T | _Raised:
    try:
        return call()
    except retry_on as e:
        return _Raised(e)


def _execute_with_retry(
    call: Callable[[], T],
    name: str,
    max_retries: int,
    base_delay: float,
    retry_on: tuple[type[Exception], ...],
) -> T:
    last_exception: Exception | None = None

    for attempt in range(max_retries + 1):
        res = _attempt_call(call, retry_on)
        if not isinstance(res, _Raised):
            return res
        last_exception = res.error
        if attempt < max_retries:
            _sleep_backoff(attempt, max_retries, base_delay, res.error)

    raise RetryError(
        f"All {max_retries + 1} attempts failed for {name}",
        last_exception=last_exception,
    )


def with_retry(
    max_retries: int = DEFAULT_MAX_RETRIES,
    base_delay: float = DEFAULT_RETRY_BASE_DELAY,
    retry_on: tuple[type[Exception], ...] = (Exception,),
) -> Callable[[Callable[P, T]], Callable[P, T]]:
    """Decorator for adding retry logic with exponential backoff.

    Args:
        max_retries: Maximum number of retry attempts.
        base_delay: Base delay in seconds (doubles with each retry).
        retry_on: Tuple of exception types to retry on.

    Returns:
        Decorated function with retry logic.
    """

    def decorator(func: Callable[P, T]) -> Callable[P, T]:
        @wraps(func)
        def wrapper(*args: P.args, **kwargs: P.kwargs) -> T:
            return _execute_with_retry(
                partial(func, *args, **kwargs), func.__name__, max_retries, base_delay, retry_on
            )

        return wrapper

    return decorator


class ClobClientError(Exception):
    """Base exception for ClobClient errors."""


class ClobClient:
    """Wrapper around py-clob-client with rate limiting and retry logic.

    This client provides a clean interface for querying Polymarket CLOB data
    with built-in rate limiting (10 requests/second) and automatic retry
    with exponential backoff on transient errors.

    Example:
        >>> client = ClobClient()  # Public endpoints only; no credential
        >>> markets = client.get_markets()
        >>> orderbook = client.get_orderbook("token_id_here")
    """

    def __init__(
        self,
        host: str = DEFAULT_HOST,
        max_retries: int = DEFAULT_MAX_RETRIES,
        requests_per_second: float = MAX_REQUESTS_PER_SECOND,
    ) -> None:
        """Initialize the CLOB client.

        Args:
            host: CLOB API endpoint URL.
            max_retries: Maximum retry attempts for failed requests.
            requests_per_second: Rate limit for API requests.
        """
        self._host = host
        self._max_retries = max_retries
        self._rate_limiter = RateLimiter(requests_per_second)

        # Initialize the underlying client (read-only, no auth needed for queries)
        self._client = BaseClobClient(host)

        logger.info(
            "Initialized ClobClient with host=%s, rate_limit=%.1f req/s",
            host,
            requests_per_second,
        )

    def _fetch_simplified_markets(self, cursor: str | None) -> SimplifiedMarketsResponse:
        if cursor:
            return self._client.get_simplified_markets(cursor)
        return self._client.get_simplified_markets()

    @staticmethod
    def _extract_page_markets(
        market_list: list[dict[str, object]], active_only: bool
    ) -> list[Market]:
        markets: list[Market] = []
        for market_data in market_list:
            market = ClobClient._parse_page_market(market_data)
            if market is not None and not (active_only and market.closed):
                markets.append(market)
        return markets

    @staticmethod
    def _parse_page_market(data: dict[str, object]) -> Market | None:
        try:
            return Market.from_dict(data)
        except ValueError as exc:
            logger.warning("Skipping invalid market: %s", redact_exception_message(exc))
            return None

    @staticmethod
    def is_terminal_cursor(next_cursor: str | None) -> bool:
        """Return whether the listing has no further page."""
        return not next_cursor or next_cursor == "LTE="

    def _read_market_page(
        self, cursor: str | None, active_only: bool
    ) -> tuple[list[Market], str | None]:
        self._rate_limiter.acquire_sync()
        response = self._fetch_simplified_markets(cursor)
        return (
            self._extract_page_markets(response.get("data", []), active_only),
            response.get("next_cursor"),
        )

    def get_markets_page(
        self, cursor: str | None, active_only: bool = True
    ) -> tuple[list[Market], str | None]:
        """Read one listing page, retrying that cursor if the request fails."""
        return _execute_with_retry(
            partial(self._read_market_page, cursor, active_only),
            "get_markets_page",
            self._max_retries,
            DEFAULT_RETRY_BASE_DELAY,
            (Exception,),
        )

    @with_retry()
    def get_markets(self, active_only: bool = True) -> list[Market]:
        """Fetch all markets from the CLOB.

        Args:
            active_only: If True, only return active (non-closed) markets.

        Returns:
            List of Market objects.
        """
        all_markets: list[Market] = []
        cursor: str | None = None

        while True:
            page, cursor = self._read_market_page(cursor, active_only)
            all_markets.extend(page)
            if self.is_terminal_cursor(cursor):
                break

        logger.debug("Fetched %d markets", len(all_markets))
        return all_markets

    @with_retry()
    def get_market(self, condition_id: str) -> Market:
        """Fetch a specific market by its condition ID.

        Args:
            condition_id: The market's condition ID.

        Returns:
            Market object.

        Raises:
            ClobClientError: If the market is not found.
        """
        self._rate_limiter.acquire_sync()

        try:
            response = self._client.get_market(condition_id)
            return Market.from_dict(response)
        except Exception as e:
            raise ClobClientError(
                f"Failed to fetch market {condition_id}: {redact_exception_message(e)}"
            ) from e

    @with_retry()
    def get_orderbook(self, token_id: str) -> Orderbook:
        """Fetch the orderbook for a specific token.

        Args:
            token_id: The token ID to fetch the orderbook for.

        Returns:
            Orderbook object with bids, asks, and spread information.
        """
        self._rate_limiter.acquire_sync()

        try:
            orderbook = self._client.get_order_book(token_id)
            return Orderbook.from_clob_orderbook(orderbook)
        except Exception as e:
            raise ClobClientError(
                f"Failed to fetch orderbook for {token_id}: {redact_exception_message(e)}"
            ) from e

    @with_retry()
    def get_orderbooks(self, token_ids: list[str]) -> list[Orderbook]:
        """Fetch orderbooks for multiple tokens in a single request.

        Args:
            token_ids: List of token IDs to fetch orderbooks for.

        Returns:
            List of Orderbook objects.
        """
        self._rate_limiter.acquire_sync()

        params = [BookParams(token_id=tid) for tid in token_ids]

        try:
            orderbooks = self._client.get_order_books(params)
            return [Orderbook.from_clob_orderbook(ob) for ob in orderbooks]
        except Exception as e:
            raise ClobClientError(
                f"Failed to fetch orderbooks: {redact_exception_message(e)}"
            ) from e

    @with_retry()
    def get_midpoint(self, token_id: str) -> str | None:
        """Fetch the midpoint price for a token.

        Args:
            token_id: The token ID.

        Returns:
            Midpoint price as a string, or None if unavailable.
        """
        self._rate_limiter.acquire_sync()

        try:
            response = self._client.get_midpoint(token_id)
            mid = response.get("mid")
            return str(mid) if mid is not None else None
        except Exception as e:
            logger.warning(
                "Failed to get midpoint for %s: %s", token_id, redact_exception_message(e)
            )
            return None

    @with_retry()
    def get_price(self, token_id: str, side: str = "BUY") -> str | None:
        """Fetch the best price for a token on a given side.

        Args:
            token_id: The token ID.
            side: Either "BUY" or "SELL".

        Returns:
            Best price as a string, or None if unavailable.
        """
        self._rate_limiter.acquire_sync()

        try:
            response = self._client.get_price(token_id, side=side)
            price = response.get("price")
            return str(price) if price is not None else None
        except Exception as e:
            logger.warning(
                "Failed to get %s price for %s: %s",
                side,
                token_id,
                redact_exception_message(e),
            )
            return None

    def health_check(self) -> bool:
        """Check if the CLOB API is reachable.

        Returns:
            True if the API responds with "OK", False otherwise.
        """
        try:
            self._rate_limiter.acquire_sync()
            result = self._client.get_ok()
            return str(result) == "OK"
        except Exception as e:
            logger.error("Health check failed: %s", redact_exception_message(e))
            return False

    def get_server_time(self) -> int | None:
        """Get the server timestamp.

        Returns:
            Server timestamp in milliseconds, or None on error.
        """
        try:
            self._rate_limiter.acquire_sync()
            result = self._client.get_server_time()
            return int(result) if result is not None else None
        except Exception as e:
            logger.error("Failed to get server time: %s", redact_exception_message(e))
            return None
