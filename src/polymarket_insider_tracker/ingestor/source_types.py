"""Shared acquisition page types and source errors."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass

from polymarket_insider_tracker.ingestor._http_attempt import TerminalReason, TransientKind

Clock = Callable[[], float]
Sleeper = Callable[[float], Awaitable[None]]


class TradesSourceError(Exception):
    """Base error for the trades source; messages never carry a query string or credential."""

    def __init__(self, message: str, *, status: int | None) -> None:
        super().__init__(message)
        self.status = status


class TradesTransientError(TradesSourceError):
    """A retryable failure: transport error, timeout, throttling, 5xx, or unparseable body."""

    def __init__(
        self,
        message: str,
        *,
        status: int | None,
        kind: TransientKind,
        retry_after_seconds: float = 0.0,
    ) -> None:
        super().__init__(message, status=status)
        self.kind = kind
        self.retry_after_seconds = retry_after_seconds

    @property
    def timeout(self) -> bool:
        return self.kind == "timeout"


class TradesTerminalError(TradesSourceError):
    """A non-retryable failure: a terminal HTTP status or an incompatible response schema."""

    def __init__(self, message: str, *, status: int | None, reason: TerminalReason) -> None:
        super().__init__(message, status=status)
        self.reason = reason


@dataclass(frozen=True)
class TradesRequest:
    """The documented query parameters of one page request."""

    offset: int
    taker_only: bool
    start: int
    end: int


@dataclass(frozen=True)
class ResponseHeaders:
    """The cache-related response headers the smoke record reports."""

    cache_control: str | None
    cf_cache_status: str | None
    age: str | None


@dataclass(frozen=True)
class TradesPage:
    """One successful page: raw rows plus provenance for parsing, status, and evidence."""

    request: TradesRequest
    rows: tuple[object, ...]
    received_at: float
    attempts: int
    http_status: int
    body_sha256: str
    headers: ResponseHeaders


def start_for(boundary_time: int | None, horizon_seconds: int) -> int:
    """The documented ``start`` bound: boundary minus horizon, or ``0`` on first start."""
    if boundary_time is None:
        return 0
    return max(0, boundary_time - horizon_seconds)
