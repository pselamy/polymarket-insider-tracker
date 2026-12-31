from __future__ import annotations

import json
import sqlite3
import subprocess
from dataclasses import replace
from datetime import timedelta
from email.utils import formatdate
from fractions import Fraction
from typing import TYPE_CHECKING

import httpx
import pytest
from hypothesis import example, given
from hypothesis import strategies as st
from scripts.pit455 import budget, fetch, protocol
from scripts.pit455.budget import CaptureStopped, Mode
from scripts.pit455.fetch import Scope, collect, estimate
from scripts.pit455.pages import Query, Walk
from scripts.pit455.protocol import (
    APPROVAL,
    Seal,
    eligible_market,
    load_merged_seal,
    parse_seal,
    period,
)
from tests.pit455.test_replay import no_wait, page, trade

if TYPE_CHECKING:
    from pathlib import Path

    from scripts.pit455.cli import Study


def transport(*, cursor: str | None = None) -> httpx.MockTransport:
    return httpx.MockTransport(lambda _request: httpx.Response(200, json=page(cursor=cursor)))


@pytest.mark.parametrize("reason", ["folder", "cap", "continue"])
async def test_capture_refuses_an_unapproved_first_command(
    job: Study, seal: Seal, reason: str
) -> None:
    # Arrange
    invocations = {
        "folder": (
            replace(job, folder=job.folder.with_name("another")),
            Mode.PILOT,
            1,
            "fixed capture",
        ),
        "cap": (job, Mode.PILOT, 3, "single command"),
        "continue": (job, Mode.CONTINUE, 1, "missing request ledger"),
    }
    selected, mode, cap, message = invocations[reason]

    # Act / Assert
    with pytest.raises((ValueError, CaptureStopped), match=message):
        await collect(
            selected,
            Scope.PARTICIPANTS,
            cap,
            seal=seal,
            mode=mode,
            transport=transport(),
            pause=no_wait,
        )


def test_creating_the_ledger_does_not_count_as_the_pilot(job: Study, seal: Seal) -> None:
    # Arrange / Act / Assert
    with (
        budget.ledger(job.folder, seal.fingerprint, Mode.PILOT) as opened,
        pytest.raises(CaptureStopped, match="^start with the pilot command$"),
    ):
        opened.ceiling(Mode.CONTINUE, 1)


@pytest.mark.parametrize("has_pages", [True, False])
async def test_removing_the_ledger_cannot_reset_the_approval(
    job: Study, seal: Seal, has_pages: bool
) -> None:
    # Arrange
    if has_pages:
        Walk(job.folder, Query("condition", job.condition)).save(page())
    else:
        failed = httpx.MockTransport(lambda _request: httpx.Response(503))
        with pytest.raises(CaptureStopped, match="HTTP 503"):
            await collect(
                job,
                Scope.PARTICIPANTS,
                1,
                seal=seal,
                mode=Mode.PILOT,
                transport=failed,
                pause=no_wait,
            )
        (job.folder / "requests.sqlite3").unlink()

    # Act / Assert
    with pytest.raises(CaptureStopped, match="missing request ledger"):
        await collect(
            job,
            Scope.PARTICIPANTS,
            1,
            seal=seal,
            mode=Mode.PILOT,
            transport=transport(),
            pause=no_wait,
        )


@pytest.mark.parametrize("pilot_cap", [1, 2])
async def test_pilot_stops_at_its_page_limit_and_reports_a_new_estimate(
    job: Study, seal: Seal, pilot_cap: int
) -> None:
    # Arrange
    def serve(request: httpx.Request) -> httpx.Response:
        cursor = request.url.params.get("cursor", "")
        row = trade(job.start, len(cursor) + 1)
        return httpx.Response(200, json=page(row, cursor=f"{cursor}n"))

    # Act
    await collect(
        job,
        Scope.PARTICIPANTS,
        pilot_cap,
        seal=seal,
        mode=Mode.PILOT,
        transport=httpx.MockTransport(serve),
        pause=no_wait,
    )
    report = estimate(job, seal)

    # Assert
    assert report == {
        "attempts_used": pilot_cap,
        "attempts_left": 300 - pilot_cap,
        "target_participant_pages": pilot_cap,
        "target_participants_complete": False,
        "oldest_recorded_day_utc": "2026-12-21",
        "pilot_distinct_study_accounts": 1,
        "estimated_total_attempts": 120,
    }


async def test_capture_binds_the_ledger_to_the_approval_and_seal(job: Study, seal: Seal) -> None:
    # Arrange / Act
    await collect(
        job, Scope.PARTICIPANTS, 1, seal=seal, mode=Mode.PILOT, transport=transport(), pause=no_wait
    )

    # Assert
    with sqlite3.connect(job.folder / "requests.sqlite3") as db:
        assert db.execute("SELECT approval, seal FROM study").fetchone() == (
            APPROVAL,
            seal.fingerprint,
        )


def test_second_writer_cannot_open_the_same_ledger(job: Study, seal: Seal) -> None:
    # Arrange / Act / Assert
    with (
        budget.ledger(job.folder, seal.fingerprint, Mode.PILOT),
        pytest.raises(BlockingIOError),
        budget.ledger(job.folder, seal.fingerprint, Mode.CONTINUE),
    ):
        pass


def test_a_different_seal_cannot_reuse_the_ledger(job: Study, seal: Seal) -> None:
    # Arrange
    with budget.ledger(job.folder, seal.fingerprint, Mode.PILOT):
        pass

    # Act / Assert
    with (
        pytest.raises(CaptureStopped, match="different approval or market seal"),
        budget.ledger(job.folder, "changed", Mode.CONTINUE),
    ):
        pass


async def test_pilot_gets_are_anonymous_and_paced(job: Study, seal: Seal) -> None:
    # Arrange
    traffic: list[tuple[str, str | None, str | None]] = []
    pauses: list[float] = []

    async def pause(seconds: float) -> None:
        pauses.append(seconds)

    def serve(request: httpx.Request) -> httpx.Response:
        traffic.append(
            (request.method, request.headers.get("Authorization"), request.headers.get("Cookie"))
        )
        return httpx.Response(
            200,
            json=page(cursor=None if "cursor" in request.url.params else "next"),
            headers={"Set-Cookie": "synthetic=session; Path=/"},
        )

    # Act
    await collect(
        job,
        Scope.PARTICIPANTS,
        2,
        seal=seal,
        mode=Mode.PILOT,
        transport=httpx.MockTransport(serve),
        pause=pause,
    )

    # Assert
    assert (traffic, pauses) == ([("GET", None, None), ("GET", None, None)], [2, 2])


def test_attempt_300_is_the_last_attempt_across_reopened_ledgers(job: Study, seal: Seal) -> None:
    # Arrange
    with budget.ledger(job.folder, seal.fingerprint, Mode.PILOT) as initial:
        for _ in range(2):
            initial.charge(2)
    with budget.ledger(job.folder, seal.fingerprint, Mode.CONTINUE) as continuation:
        ceiling = continuation.ceiling(Mode.CONTINUE, 298)
        for _ in range(298):
            continuation.charge(ceiling)

    # Act / Assert
    with (
        budget.ledger(job.folder, seal.fingerprint, Mode.CONTINUE) as reopened,
        pytest.raises(CaptureStopped, match="remaining budget of 0"),
    ):
        reopened.ceiling(Mode.CONTINUE, 1)


@pytest.mark.parametrize("http_date", [False, True])
async def test_provider_retry_after_blocks_the_next_command(
    job: Study, seal: Seal, monkeypatch: pytest.MonkeyPatch, http_date: bool
) -> None:
    # Arrange
    now = 1_800_000_000.0
    monkeypatch.setattr(budget, "time", lambda: now)
    monkeypatch.setattr(fetch, "time", lambda: now)
    header = formatdate(now + 7, usegmt=True) if http_date else "7"
    throttle = httpx.MockTransport(
        lambda _request: httpx.Response(429, headers={"Retry-After": header})
    )
    await collect(
        job, Scope.PARTICIPANTS, 1, seal=seal, mode=Mode.PILOT, transport=transport(), pause=no_wait
    )
    with pytest.raises(CaptureStopped, match="HTTP 429"):
        await collect(
            job, Scope.VOLUME, 1, seal=seal, mode=Mode.CONTINUE, transport=throttle, pause=no_wait
        )

    # Act / Assert
    with pytest.raises(CaptureStopped, match="provider wait still in effect for 6 seconds"):
        now += 1
        await collect(
            job,
            Scope.VOLUME,
            1,
            seal=seal,
            mode=Mode.CONTINUE,
            transport=transport(),
            pause=no_wait,
        )


@pytest.mark.parametrize(("retry", "delay"), [(None, 0), ("1", 1)])
async def test_only_a_positive_provider_wait_is_recorded(
    job: Study, seal: Seal, monkeypatch: pytest.MonkeyPatch, retry: str | None, delay: int
) -> None:
    # Arrange
    now = 1_800_000_000.0
    monkeypatch.setattr(fetch, "time", lambda: now)
    headers = {} if retry is None else {"Retry-After": retry}
    throttled = httpx.MockTransport(lambda _request: httpx.Response(503, headers=headers))

    # Act
    with pytest.raises(CaptureStopped, match="HTTP 503"):
        await collect(
            job,
            Scope.PARTICIPANTS,
            1,
            seal=seal,
            mode=Mode.PILOT,
            transport=throttled,
            pause=no_wait,
        )

    # Assert
    with sqlite3.connect(job.folder / "requests.sqlite3") as db:
        assert db.execute("SELECT retry_at FROM study").fetchone() == (now + delay if delay else 0,)


async def test_continuation_can_fit_an_estimate_of_exactly_300_attempts(
    job: Study, seal: Seal
) -> None:
    # Arrange
    rows = [trade(job.start, index, wallet=f"0x{index:040x}") for index in range(1, 41)]
    pilot = httpx.MockTransport(lambda _request: httpx.Response(200, json=page(*rows)))
    await collect(
        job, Scope.PARTICIPANTS, 1, seal=seal, mode=Mode.PILOT, transport=pilot, pause=no_wait
    )

    # Act
    result = await collect(
        job, Scope.VOLUME, 1, seal=seal, mode=Mode.CONTINUE, transport=transport(), pause=no_wait
    )

    # Assert
    assert (result, estimate(job, seal)["estimated_total_attempts"]) == (2, 300)


async def test_continue_stops_when_the_pilot_estimate_exceeds_the_approval(
    job: Study, seal: Seal
) -> None:
    # Arrange
    rows = [trade(job.start, i, wallet=f"0x{i:040x}") for i in range(1, 46)]
    pilot = httpx.MockTransport(lambda _request: httpx.Response(200, json=page(*rows)))
    await collect(
        job, Scope.PARTICIPANTS, 1, seal=seal, mode=Mode.PILOT, transport=pilot, pause=no_wait
    )

    # Act / Assert
    with pytest.raises(CaptureStopped, match="estimate of 336 exceeds the approval"):
        await collect(
            job,
            Scope.VOLUME,
            1,
            seal=seal,
            mode=Mode.CONTINUE,
            transport=transport(),
            pause=no_wait,
        )


@example(offset=-901)
@example(offset=-900)
@example(offset=900)
@example(offset=901)
@given(offset=st.integers(min_value=-3_600, max_value=3_600))
def test_strike_band_edges(offset: int) -> None:
    # Arrange
    second = int((protocol.STRIKE + timedelta(seconds=offset)).timestamp())
    limit = int(protocol.UNCERTAINTY.total_seconds())
    expected = "before" if offset < -limit else "after" if offset > limit else "uncertain"

    # Act / Assert
    assert period(second) == expected


def test_seal_excludes_other_cuba_questions_and_breaks_ties_by_condition(
    catalog: dict[str, object],
    candidates: list[dict[str, str | bool]],
) -> None:
    # Arrange
    closest_sibling = {
        **candidates[0],
        "condition_id": "0x" + "0" * 64,
        "question": "US strikes Havana again?",
        "us_cuba_related": True,
    }
    catalog["candidates"] = [closest_sibling, *reversed(candidates)]
    expected = tuple(f"0x{i:064x}" for i in range(1, 6))

    # Act
    result = parse_seal(json.dumps(catalog).encode())

    # Assert
    assert tuple(selection.market.condition for selection in result.controls) == expected


@pytest.mark.parametrize(
    ("question", "deadline_offset", "turnover", "eligible"),
    [
        ("Candidate", 86_400, 1_000, True),
        ("Candidate", -86_400, 1_000, True),
        ("Candidate", 86_401, 1_000, False),
        ("Candidate", 0, 499, False),
        ("Candidate", 0, 500, True),
        ("Candidate", 0, 2_000, True),
        ("Candidate", 0, 2_001, False),
        ("Cuban military action?", 0, 1_000, False),
    ],
)
def test_matching_uses_the_registered_turnover_and_deadline_bands(
    seal: Seal, question: str, deadline_offset: int, turnover: int, eligible: bool
) -> None:
    # Arrange
    candidate = replace(
        seal.controls[0].market,
        question=question,
        deadline=seal.target.deadline + deadline_offset,
        turnover=Fraction(turnover),
    )

    # Act / Assert
    assert eligible_market(seal.target, candidate) is eligible


@pytest.mark.parametrize("matching", [False, True])
def test_capture_seal_must_match_upstream_main(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, catalog: dict[str, object], matching: bool
) -> None:
    # Arrange
    helper = ("git", "-C", str(tmp_path))
    subprocess.run([*helper, "init", "-q"], check=True)
    seal_file = tmp_path / protocol.SEAL_PATH
    seal_file.parent.mkdir(parents=True)
    content = json.dumps(catalog)
    seal_file.write_text(content, encoding="utf-8")
    subprocess.run([*helper, "add", protocol.SEAL_PATH], check=True)
    subprocess.run(
        [
            *helper,
            "-c",
            "user.name=Replay test",
            "-c",
            "user.email=replay@example.invalid",
            "commit",
            "-qm",
            "invented catalog",
        ],
        check=True,
    )
    subprocess.run([*helper, "update-ref", protocol.UPSTREAM_MAIN, "HEAD"], check=True)
    if not matching:
        seal_file.write_text(content + "\n", encoding="utf-8")
    monkeypatch.setattr(protocol, "REPOSITORY", tmp_path)

    # Act
    try:
        frozen = load_merged_seal()
        loaded = frozen.fingerprint == parse_seal(content.encode()).fingerprint
    except ValueError:
        loaded = False

    # Assert
    assert loaded is matching
