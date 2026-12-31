from __future__ import annotations

import json
import sqlite3
import subprocess
import sys
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING

import httpx
import pytest
from hypothesis import given
from hypothesis import strategies as st
from scripts.pit455 import protocol
from scripts.pit455.budget import CaptureStopped, Mode, ledger
from scripts.pit455.cli import Study
from scripts.pit455.fetch import Scope, collect
from scripts.pit455.pages import Query, Walk
from scripts.pit455.protocol import Seal
from scripts.pit455.replay import MarketVolume, publish_study, replay
from scripts.pit455.report import short_address

if TYPE_CHECKING:
    from typing import Literal

CONDITION = "0x" + "ab" * 32
WALLET = "0x" + "12" * 20
OTHER = "0x" + "34" * 20
START = protocol.START
END = START + 10
REPOSITORY = Path(__file__).resolve().parents[2]


def trade(
    second: int, index: int, *, wallet: str = WALLET, side: str = "BUY", size: int = 2000
) -> dict[str, object]:
    return {
        "proxy_wallet": wallet,
        "condition_id": CONDITION,
        "token_id": "123",
        "transaction_hash": f"0x{index:064x}",
        "timestamp": second,
        "side": side,
        "price": "0.5",
        "size": size,
    }


def page(*rows: dict[str, object], cursor: str | None = None) -> dict[str, object]:
    return {
        "data": list(rows),
        "pagination": {"has_more": cursor is not None, "next_cursor": cursor},
    }


def record_market(
    folder: Path, participants: list[dict[str, object]], takers: list[dict[str, object]]
) -> None:
    Walk(folder, Query("condition", CONDITION)).save(page(*participants))
    Walk(folder, Query("condition", CONDITION, taker_only=True)).save(page(*takers))


async def test_partial_market_walk_cannot_produce_a_report(tmp_path: Path) -> None:
    Walk(tmp_path, Query("condition", CONDITION)).save(page(cursor="more"))
    Walk(tmp_path, Query("condition", CONDITION, taker_only=True)).save(page())

    with pytest.raises(ValueError, match="complete market walks"):
        await replay(tmp_path, CONDITION, START, END)


async def test_report_contains_both_sides_and_hides_addresses(tmp_path: Path) -> None:
    buy = trade(START, 1)
    sell = trade(START + 1, 2, wallet=OTHER, side="SELL")
    record_market(tmp_path, [sell, buy, buy, trade(END, 3)], [buy, sell])

    rows = await replay(tmp_path, CONDITION, START, END)

    assert [
        (
            short_address(row.observation.event.wallet_address),
            row.observation.event.side,
            row.observation.event.price,
        )
        for row in rows
    ] == [
        ("0x121212…1212", "BUY", Decimal("0.5")),
        ("0x343434…3434", "SELL", Decimal("0.5")),
    ]


@pytest.mark.parametrize(
    ("history", "age", "proxy_score"),
    [
        ("missing", None, "0.450"),
        ("partial", None, "0.450"),
        ("unmatched", None, "0.450"),
        ("old", 48 * 3600 + 1, "0.450"),
        ("boundary", 48 * 3600, "0.780"),
        ("first", 0, "0.780"),
    ],
)
async def test_wallet_counterfactual_uses_complete_matching_address_history(
    tmp_path: Path,
    history: Literal["missing", "partial", "unmatched", "old", "boundary", "first"],
    age: int | None,
    proxy_score: str,
) -> None:
    evaluated = trade(START, 1)
    earlier = trade(START - 1, 2, wallet=OTHER)
    record_market(tmp_path, [evaluated, earlier], [earlier, evaluated])
    history_pages = {
        "partial": page(evaluated, cursor="more"),
        "unmatched": page(earlier),
        "old": page(evaluated, trade(START - 48 * 3600 - 1, 3)),
        "boundary": page(evaluated, trade(START - 48 * 3600, 3)),
        "first": page(earlier, evaluated),
    }
    if history != "missing":
        Walk(tmp_path, Query("user", WALLET, end=START)).save(history_pages[history])

    (row,) = await replay(tmp_path, CONDITION, START, END)

    assert (str(row.default), str(row.proxy), row.new_wallet_flag, row.age) == (
        "0.450",
        proxy_score,
        None if age is None else False,
        age,
    )


@given(offsets=st.lists(st.integers(-86_402, 3), max_size=25))
def test_taker_volume_sums_only_distinct_rows_from_prior_24_hours(offsets: list[int]) -> None:
    # Always exercise both boundaries as well as variable rows and duplicate page observations.
    offsets = [-86_401, -86_400, -1, 0, 1, *offsets]
    rows = [trade(START + offset, index, size=6) for index, offset in enumerate(offsets)]
    with TemporaryDirectory() as directory:
        walk = Walk(Path(directory), Query("condition", CONDITION, taker_only=True))
        walk.save(page(*rows, cursor="next"))
        walk.save(page(*rows))

        volume = MarketVolume.from_walk(walk).before(START)

    assert volume == sum(Decimal(3) for offset in offsets if -86_400 <= offset < 0)


async def no_wait(_seconds: float) -> None:
    pass


async def test_capture_uses_the_configured_http_deadline(job: Study, seal: Seal) -> None:
    # Arrange
    timeouts: list[object] = []

    def serve(request: httpx.Request) -> httpx.Response:
        timeouts.append(request.extensions.get("timeout"))
        return httpx.Response(200, json=page())

    # Act
    await collect(
        job,
        Scope.PARTICIPANTS,
        1,
        seal=seal,
        mode=Mode.PILOT,
        transport=httpx.MockTransport(serve),
        pause=no_wait,
    )

    # Assert
    assert timeouts == [httpx.Timeout(15).as_dict()]


async def test_resume_uses_the_cumulative_cap_and_the_saved_cursor(job: Study, seal: Seal) -> None:
    # Arrange
    requests: list[tuple[str, dict[str, str]]] = []

    def serve(request: httpx.Request) -> httpx.Response:
        requests.append((f"{request.url.host}{request.url.path}", dict(request.url.params)))
        if request.url.params.get("cursor") == "more":
            return httpx.Response(200, json=page(trade(START, 2)))
        return httpx.Response(200, json=page(trade(START + 1, 1), cursor="more"))

    options = httpx.MockTransport(serve)

    # Act
    await collect(
        job, Scope.PARTICIPANTS, 1, seal=seal, mode=Mode.PILOT, transport=options, pause=no_wait
    )
    attempts = await collect(
        job, Scope.PARTICIPANTS, 1, seal=seal, mode=Mode.CONTINUE, transport=options, pause=no_wait
    )

    # Assert
    endpoint = "data-api.polymarket.com/v2/trades"
    filters = {"condition": CONDITION, "taker_only": "false"}
    assert (attempts, requests) == (
        2,
        [(endpoint, {**filters, "limit": "1000"}), (endpoint, {**filters, "cursor": "more"})],
    )


async def test_resume_with_cap_below_prior_spending_refuses_new_attempts(
    job: Study, seal: Seal
) -> None:
    # Arrange
    transport = httpx.MockTransport(
        lambda _request: httpx.Response(200, json=page(trade(START, 1)))
    )
    await collect(
        job, Scope.PARTICIPANTS, 1, seal=seal, mode=Mode.PILOT, transport=transport, pause=no_wait
    )

    # Act / Assert
    with pytest.raises(CaptureStopped, match="remaining budget of 299"):
        await collect(
            job,
            Scope.VOLUME,
            300,
            seal=seal,
            mode=Mode.CONTINUE,
            transport=transport,
            pause=no_wait,
        )


@pytest.mark.parametrize("status", [302, 429, 503])
async def test_failed_attempt_is_charged_without_redirect_or_retry(
    job: Study, seal: Seal, status: int
) -> None:
    # Arrange
    hosts: list[str] = []

    def serve(request: httpx.Request) -> httpx.Response:
        hosts.append(request.url.host)
        return httpx.Response(
            status, headers={"Location": "https://example.invalid", "Retry-After": "7"}
        )

    # Act
    with pytest.raises(CaptureStopped, match=f"HTTP {status}"):
        await collect(
            job,
            Scope.PARTICIPANTS,
            1,
            seal=seal,
            mode=Mode.PILOT,
            transport=httpx.MockTransport(serve),
            pause=no_wait,
        )

    # Assert
    with sqlite3.connect(job.folder / "requests.sqlite3") as db:
        assert (db.execute("SELECT COUNT(*) FROM attempts").fetchone(), hosts) == (
            (1,),
            ["data-api.polymarket.com"],
        )


async def test_wallet_scope_caps_each_history_and_uses_the_study_end(
    job: Study, seal: Seal
) -> None:
    # Arrange
    early, late = trade(START, 1), trade(START + 1, 2, wallet=OTHER, size=1999)
    participant = httpx.MockTransport(lambda _request: httpx.Response(200, json=page(early, late)))
    await collect(
        job, Scope.PARTICIPANTS, 1, seal=seal, mode=Mode.PILOT, transport=participant, pause=no_wait
    )
    save_other_market_walks(job, seal)
    requests: list[dict[str, str]] = []

    def serve(request: httpx.Request) -> httpx.Response:
        params = dict(request.url.params)
        requests.append(params)
        next_cursor = f"more{params.get('cursor', '')}"
        return httpx.Response(200, json=page(cursor=next_cursor))

    # Act
    await collect(
        job,
        Scope.WALLETS,
        10,
        seal=seal,
        mode=Mode.CONTINUE,
        transport=httpx.MockTransport(serve),
        pause=no_wait,
    )

    # Assert
    filters = {"taker_only": "false", "start": "1"}
    assert requests == [
        {**filters, "user": wallet, "end": str(second), **pagination}
        for wallet, second in [(OTHER, START + 1), (WALLET, START)]
        for pagination in [{"limit": "1000"}, {"cursor": "more"}, {"cursor": "moremore"}]
    ]


def save_other_market_walks(
    job: Study, seal: Seal, sample: dict[str, list[dict[str, object]]] | None = None
) -> None:
    participants = sample or {}
    with ledger(job.folder, seal.fingerprint, Mode.CONTINUE) as opened:
        for index, market in enumerate(seal.markets):
            if index:
                opened.charge(300)
                rows = participants.get(market.condition, [])
                Walk(job.folder, Query("condition", market.condition)).save(page(*rows))
            opened.charge(300)
            Walk(job.folder, Query("condition", market.condition, taker_only=True)).save(page())


async def test_wallet_scope_does_not_extend_an_already_longer_walk(job: Study, seal: Seal) -> None:
    # Arrange
    evaluated = trade(START, 1)
    transport = httpx.MockTransport(lambda _request: httpx.Response(200, json=page(evaluated)))
    await collect(
        job, Scope.PARTICIPANTS, 1, seal=seal, mode=Mode.PILOT, transport=transport, pause=no_wait
    )
    save_other_market_walks(job, seal)
    walk = Walk(job.folder, Query("user", WALLET, end=START))
    with ledger(job.folder, seal.fingerprint, Mode.CONTINUE) as opened:
        for index in range(4):
            opened.charge(300)
            walk.save(page(evaluated, cursor=f"cursor{index}"))

    # Act
    attempts = await collect(
        job, Scope.WALLETS, 1, seal=seal, mode=Mode.CONTINUE, transport=transport, pause=no_wait
    )

    # Assert
    assert attempts == 16


def test_recording_omits_profile_fields(tmp_path: Path) -> None:
    query = Query("condition", CONDITION)
    row = trade(START, 1)
    walk = Walk(tmp_path, query)

    walk.save(page({**row, "name": "Invented profile", "bio": "Invented bio"}))

    path = query.directory(tmp_path) / "0000.json"
    assert json.loads(path.read_text(encoding="utf-8"))["body"] == page(row)


@pytest.mark.parametrize("cursor", ["", "more"])
def test_invalid_cursor_cannot_advance_a_walk(tmp_path: Path, cursor: str) -> None:
    walk = Walk(tmp_path, Query("condition", CONDITION))
    walk.save(page(trade(START, 1), cursor="more"))

    with pytest.raises(ValueError, match="repeated continuation cursor"):
        walk.save(page(trade(START, 2), cursor=cursor))


def test_fetch_cli_without_cap_never_creates_capture(tmp_path: Path) -> None:
    capture = tmp_path / "capture"

    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "scripts.pit455.fetch",
            f"--folder={capture}",
            f"--condition={CONDITION}",
            f"--start={START}",
            f"--end={END}",
            "--scope=participants",
        ],
        cwd=REPOSITORY,
        capture_output=True,
        text=True,
        check=False,
    )

    assert (
        result.returncode != 0,
        "supply --cap" in (result.stdout + result.stderr),
        capture.exists(),
    ) == (
        True,
        True,
        False,
    )


def test_replay_cli_prints_research_disclaimer(
    job: Study,
    seal: Seal,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    # Arrange
    monkeypatch.setattr(protocol, "load_merged_seal", lambda: seal)
    with ledger(job.folder, seal.fingerprint, Mode.PILOT) as opened:
        opened.charge(300)
        Walk(job.folder, Query("condition", seal.target.condition)).save(page())
    save_other_market_walks(job, seal)

    # Act
    publish_study(job)

    # Assert
    assert json.loads(capsys.readouterr().out)["disclaimer"] == "Suspicious timing is not proof."


def test_importing_replay_helpers_leaves_process_cli_state_alone() -> None:
    script = """
import json
import sys
from absl import flags
before = set(flags.FLAGS)
from scripts.pit455 import fetch, replay
print(json.dumps([sorted(set(flags.FLAGS) - before), "absl.app" in sys.modules]))
"""

    result = subprocess.run(
        [sys.executable, "-c", script],
        cwd=REPOSITORY,
        capture_output=True,
        text=True,
        check=True,
    )

    assert json.loads(result.stdout) == [[], False]
