"""The strictly increasing, clock-safe cycle cutoff shared by both acquisition paths.

Every acquisition cycle computes a client-enforced ``end`` that is strictly greater than the
previous cycle's yet never ahead of the local clock; rows newer than ``end`` are deferred until a
later cycle's cutoff reaches them. On the retired v1 ``/trades`` feed, the 2026-09-09 probe
recorded in ``specs/001-supported-trade-ingestion/research.md`` observed distinct ``end`` values
avoiding shared edge-cache hits while still returning rows newer than ``end``. On Data API v2
``/v2/trades``, provider documentation recorded in this repository states that ``start`` and
``end`` are honored on per-user queries only (ignored on non-user feeds), and any effect of
changing ``end`` on shared caching is undocumented and unmeasured.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable

Clock = Callable[[], float]
Sleeper = Callable[[float], Awaitable[None]]


class CycleCutoff:
    """The next strictly increasing cycle ``end``, waiting if it would run ahead of the clock."""

    def __init__(self, clock: Clock, sleeper: Sleeper) -> None:
        self._clock = clock
        self._sleeper = sleeper
        self._last: int | None = None

    @property
    def last(self) -> int | None:
        return self._last

    def restore(self, end: int | None) -> None:
        """Continue the strictly increasing sequence from a durable checkpoint."""
        self._last = end

    async def next(self) -> int:
        """Return the next ``end``, sleeping only when it would exceed the current clock."""
        now = self._clock()
        end = int(now) if self._last is None else max(self._last + 1, int(now))
        if end > now:
            await self._sleeper(end - now)
        self._last = end
        return end
