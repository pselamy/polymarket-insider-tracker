"""Offline receipt accounting for abruptly terminated requests."""

from __future__ import annotations

import asyncio
import multiprocessing
from multiprocessing.synchronize import Event
from pathlib import Path

import httpx
from scripts.e2e_smoke.httpx_guard import Evidence, GuardedTransport
from scripts.e2e_smoke.policy import Budget
from scripts.e2e_smoke.receipt import request_summary


def _interrupted(directory: Path, ready: Event) -> None:
    async def stalled(_request: httpx.Request) -> httpx.Response:
        ready.set()
        await asyncio.Event().wait()
        return httpx.Response(200)

    async def run() -> None:
        guard = GuardedTransport(
            Budget(),
            Evidence(directory),
            "https://polygon-rpc.com/",
            _test_transport=httpx.MockTransport(stalled),
        )
        async with httpx.AsyncClient(transport=guard) as client:
            await client.get("https://gamma-api.polymarket.com/markets")

    asyncio.run(run())


def test_forced_stop_preserves_interrupted_reservation(tmp_path: Path) -> None:
    context = multiprocessing.get_context("spawn")
    ready = context.Event()
    directory = tmp_path / "evidence"
    worker = context.Process(target=_interrupted, args=(directory, ready))
    worker.start()
    if not ready.wait(10):
        worker.kill()
        worker.join()
        raise RuntimeError("worker did not reach the fake transport")
    worker.kill()
    worker.join()

    counts = request_summary(directory)["gamma"]

    assert counts == {
        "reservations": 1,
        "completed responses": 0,
        "failed attempts": 0,
        "interrupted reservations": 1,
    }
