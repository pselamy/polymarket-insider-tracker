"""Subprocess entry for the CLI lifecycle stories: the real ``main()`` behind story boundaries.

``python -m tests.stories._cli_child <cli args>`` installs the same outer boundaries as
``story_app`` (real clock, real signals, real sockets), applies the scenario named by
``STORY_SCENARIO`` at a boundary, then runs ``polymarket_insider_tracker.__main__.main``. In the
``services`` configuration it uses the real PostgreSQL and Redis named by ``DATABASE_URL`` and
``REDIS_URL``; in ``hermetic`` it uses the SQLite file named by ``STORY_SQLITE`` and fakeredis.
"""

from __future__ import annotations

import asyncio
import os
import sys
from collections.abc import Callable
from functools import partial
from pathlib import Path
from threading import Thread
from typing import Any

import aiosqlite.core
import pytest
from fakeredis import FakeServer
from redis.asyncio import Redis
from tests.fakes import FakeEth, trade_row, v2_row
from tests.stories._backends import StoryBackends, create_sqlite_schema
from tests.stories._boundaries import Boundaries, install_boundaries, new_boundaries

import polymarket_insider_tracker.__main__ as cli
import polymarket_insider_tracker.pipeline as pipeline_module
import polymarket_insider_tracker.pipeline_components as components_module
from polymarket_insider_tracker.pipeline_components import build_components

SHUTDOWN_TIMEOUT_SECONDS = 1.0
# The startup stall a signal lands in; the parent signals as soon as it sees the marker.
STARTUP_STALL_SECONDS = 2.0
STARTUP_STALL_MARKER = "STORY startup stalled in build_components"
Scenario = Callable[[pytest.MonkeyPatch, Boundaries, StoryBackends], None]


def _backends() -> StoryBackends:
    if os.environ.get("STORY_CONFIG") == "services":
        return StoryBackends(
            "services", os.environ["DATABASE_URL"], os.environ["REDIS_URL"], None, None
        )
    path = Path(os.environ["STORY_SQLITE"])
    asyncio.run(create_sqlite_schema(path))
    return StoryBackends("hermetic", os.environ["DATABASE_URL"], "redis://fake", path, FakeServer())


def _healthy(patch: pytest.MonkeyPatch, boundaries: Boundaries, backends: StoryBackends) -> None:
    _ = patch, boundaries, backends


def _fail_terminally_after_first_success(boundaries: Boundaries) -> None:
    if boundaries.trade_requests > 1:
        boundaries.trades_down = 401


def _terminal(patch: pytest.MonkeyPatch, boundaries: Boundaries, backends: StoryBackends) -> None:
    _ = patch, backends
    boundaries.on_trade_request = _fail_terminally_after_first_success


def _publish_once_running(boundaries: Boundaries) -> None:
    if boundaries.trade_requests == 2:
        row = trade_row(timestamp=boundaries.now() - 1, transaction=99, wallet=99, size="5000")
        boundaries.trades.publish(v2_row(row))


def _processing_errors(
    patch: pytest.MonkeyPatch, boundaries: Boundaries, backends: StoryBackends
) -> None:
    _ = backends
    boundaries.eth = FakeEth(always_fail=True)
    install_boundaries(patch, boundaries, backends)
    boundaries.on_trade_request = _publish_once_running


async def _never_closes(*_args: object, **_kwargs: object) -> None:
    await asyncio.Event().wait()


def _hanging_redis(backends: StoryBackends, patch: pytest.MonkeyPatch) -> Callable[[], Any]:
    class _Factory:
        @classmethod
        def from_url(cls, url: str) -> Redis:
            _ = url
            client = backends.redis_client()
            patch.setattr(client, "aclose", _never_closes)
            return client

    return lambda: _Factory


def _hanging_stop(
    patch: pytest.MonkeyPatch, boundaries: Boundaries, backends: StoryBackends
) -> None:
    _ = boundaries
    patch.setattr(components_module, "_redis_factory", _hanging_redis(backends, patch))
    patch.setattr(cli.run_pipeline, "__defaults__", (SHUTDOWN_TIMEOUT_SECONDS,))


def _stalling_build(build: Callable[..., Any]) -> Callable[..., Any]:
    async def stalled(*args: Any, **kwargs: Any) -> Any:
        print(STARTUP_STALL_MARKER, flush=True)
        await asyncio.sleep(STARTUP_STALL_SECONDS)
        return await build(*args, **kwargs)

    return stalled


def _stalled_start(
    patch: pytest.MonkeyPatch, boundaries: Boundaries, backends: StoryBackends
) -> None:
    _ = boundaries, backends
    patch.setattr(pipeline_module, "build_components", _stalling_build(build_components))


SCENARIOS: dict[str, Scenario] = {
    "healthy": _healthy,
    "terminal": _terminal,
    "processing-errors": _processing_errors,
    "hanging-stop": _hanging_stop,
    "stalled-start": _stalled_start,
}


def _daemonic_sqlite_driver(patch: pytest.MonkeyPatch, backends: StoryBackends) -> None:
    """Give the SQLite stand-in PostgreSQL's process-exit semantics.

    aiosqlite runs each connection on a non-daemon worker thread. A connect cancelled mid-flight
    (a readiness probe interrupted by a stop right after start) orphans that thread, and the
    interpreter then waits on it forever after ``sys.exit``. An orphaned PostgreSQL connection is
    only a socket and cannot keep the process alive, so the stand-in's driver threads are made
    daemonic. The ``services`` configuration keeps the real psycopg driver.
    """
    if backends.sqlite_path is not None:
        patch.setattr(aiosqlite.core, "Thread", partial(Thread, daemon=True))


def main() -> None:
    backends = _backends()
    boundaries = new_boundaries(real_time=True)
    boundaries.seed_history()
    with pytest.MonkeyPatch.context() as patch:
        _daemonic_sqlite_driver(patch, backends)
        install_boundaries(patch, boundaries, backends)
        SCENARIOS[os.environ["STORY_SCENARIO"]](patch, boundaries, backends)
        cli.main(sys.argv[1:])


if __name__ == "__main__":
    main()
