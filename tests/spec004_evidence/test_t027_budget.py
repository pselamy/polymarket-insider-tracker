"""Offline request boundary and durable allocation tests."""

import asyncio
import sqlite3
from pathlib import Path
from typing import cast

import httpx
import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from scripts.spec004_evidence.t027_budget import LEDGER, BudgetExhausted, Phase, RequestBudget


def seed(path: Path, phase: str, count: int) -> None:
    with sqlite3.connect(path / LEDGER) as db:
        db.executemany("INSERT INTO attempts VALUES (?, 100)", [(phase,)] * count)


def total(path: Path) -> int:
    with sqlite3.connect(path / LEDGER) as db:
        return int(db.execute("SELECT COUNT(*) FROM attempts").fetchone()[0])


async def attempt(client: httpx.AsyncClient) -> bool:
    try:
        await client.get("https://example.test")
    except httpx.ReadTimeout:
        return True
    except BudgetExhausted:
        return False
    return True


async def send(budget: RequestBudget, failures: list[str]) -> int:
    sent: list[int] = []

    def transport(request: httpx.Request) -> httpx.Response:
        sent.append(1)
        if failures:
            raise httpx.ReadTimeout(failures.pop(), request=request)
        return httpx.Response(200)

    async with httpx.AsyncClient(
        transport=httpx.MockTransport(transport), event_hooks={"request": [budget]}
    ) as client:
        for _ in range(5):
            if not await attempt(client):
                break
    return len(sent)


@settings(max_examples=20, deadline=None)
@given(phase=st.sampled_from(["capture", "read1", "read2"]), remaining=st.integers(0, 4))
def test_no_send_beyond_phase_cap(
    tmp_path_factory: pytest.TempPathFactory, phase: str, remaining: int
) -> None:
    # Arrange
    path = tmp_path_factory.mktemp("budget")
    budget = RequestBudget(path, "capture", create=True, clock=lambda: 100)
    cap = {"capture": 22000, "read1": 800, "read2": 200}[phase]
    seed(path, phase, cap - remaining)
    if phase != "capture":
        seed(path, "capture", 1)
    budget.phase = cast(Phase, phase)

    # Act
    sent = asyncio.run(send(budget, []))

    # Assert
    assert sent == remaining


@settings(max_examples=10, deadline=None)
@given(failures=st.integers(0, 5))
def test_every_attempt_including_timeouts_is_counted(
    tmp_path_factory: pytest.TempPathFactory, failures: int
) -> None:
    # Arrange
    path = tmp_path_factory.mktemp("attempts")
    budget = RequestBudget(path, "capture", create=True, clock=lambda: 100)

    # Act
    sent = asyncio.run(send(budget, ["timeout"] * failures))

    # Assert
    assert total(path) == sent == 5


@settings(max_examples=6, deadline=None)
@given(restarts=st.integers(1, 5))
def test_count_survives_restart(tmp_path_factory: pytest.TempPathFactory, restarts: int) -> None:
    # Arrange
    path = tmp_path_factory.mktemp("restart")
    first = RequestBudget(path, "capture", create=True, clock=lambda: 100)
    asyncio.run(send(first, []))

    # Act
    for _ in range(restarts):
        restarted = RequestBudget(path, "capture", clock=lambda: 101)
        asyncio.run(send(restarted, []))

    # Assert
    assert total(path) == 5 * (restarts + 1)


@pytest.mark.parametrize(
    "phase,elapsed", [("capture", 26 * 3600), ("read1", 29 * 3600), ("read2", 29 * 3600)]
)
def test_deadline_refuses_before_transport(tmp_path: Path, phase: str, elapsed: int) -> None:
    # Arrange
    RequestBudget(tmp_path, "capture", create=True, clock=lambda: 100)
    seed(tmp_path, "capture", 1)
    budget = RequestBudget(tmp_path, cast(Phase, phase), clock=lambda: 100 + elapsed)

    # Act
    sent = asyncio.run(send(budget, []))

    # Assert
    assert sent == 0
