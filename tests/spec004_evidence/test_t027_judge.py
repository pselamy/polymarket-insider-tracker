"""Offline judgment of synthetic physical receipts."""

import hashlib
import json
from datetime import UTC, datetime
from pathlib import Path

import pytest
from scripts.spec004_evidence import t027_judge as judge
from scripts.spec004_evidence import t027_partb as pb
from scripts.spec004_evidence.json_shapes import as_array, as_object, as_text
from scripts.spec004_evidence.t027_budget import RequestBudget

from polymarket_insider_tracker.ingestor.trade_row_v2 import parse_v2_trade_row
from polymarket_insider_tracker.ingestor.trade_rows import TradeObservation
from tests.fakes.trades import synthetic_wallet, trade_row
from tests.fakes.v2_walk import v2_envelope, v2_row

T0 = 1600000000
WALLET = synthetic_wallet(7)


def identity(row: dict[str, object]) -> str:
    parsed = parse_v2_trade_row(row, now=T0 + 90000)
    if not isinstance(parsed, TradeObservation):
        raise ValueError("invalid synthetic trade")
    return parsed.identity


def setup_run(
    path: Path,
    count: int,
    returned: int,
    *,
    reverse: bool = False,
    cursor: str | None = None,
    encoding: str | None = None,
) -> None:
    RequestBudget(path, "capture", create=True)
    rows = [
        v2_row(trade_row(timestamp=T0 + 4000 + n, transaction=n, wallet=7)) for n in range(count)
    ]
    captured = [
        {
            "identity": identity(row),
            "wallet": WALLET,
            "notional": "5",
            "ts": row["timestamp"],
        }
        for row in rows
    ]
    captured.append({"identity": "frame", "wallet": WALLET, "notional": "1000", "ts": T0 + 1})
    (path / "trades.jsonl").write_text("".join(json.dumps(item) + "\n" for item in captured))
    (path / "status.jsonl").write_text(
        json.dumps({"boundary_time": T0}) + "\n" + json.dumps({"boundary_time": T0 + 86400}) + "\n"
    )
    (path / "frame.json").write_text(json.dumps([WALLET]))
    (path / "sample.json").write_text(json.dumps({"sample": [WALLET], "seed": judge.SEED}))
    (path / "plan.json").write_text(json.dumps({"caps": {WALLET: 2}}))
    selected = rows[:returned]
    if not reverse:
        selected.reverse()
    body = json.dumps(v2_envelope(selected, next_cursor=cursor)).encode()
    digest = hashlib.sha256(body).hexdigest()
    (path / "bodies").mkdir()
    (path / "bodies" / digest).write_bytes(body)
    started = datetime.fromtimestamp(T0 + 90000, UTC).isoformat()
    params = {
        "user": WALLET,
        "taker_only": "false",
        "start": "1",
        "end": str(T0 + 86401),
        "limit": "1000",
    }
    record = {
        "phase": "read1",
        "outcome": 200,
        "body_sha256": digest,
        "body_length": len(body),
        "content_encoding": encoding,
        "content_type": "application/json",
        "started_utc": started,
        "started_monotonic": 0,
        "ended_utc": started,
        "ended_monotonic": 0,
        "method": "GET",
        "url": "https://data-api.polymarket.com/v2/trades",
        "query": list(params.items()),
        "attempt": 1,
        "error": None,
    }
    (path / "requests.jsonl").write_text(json.dumps(record) + "\n")
    import sqlite3

    with sqlite3.connect(path / "request-budget.sqlite3") as db:
        db.execute("INSERT INTO attempts VALUES (?, ?)", ("read1", T0 + 90000))


@pytest.mark.parametrize(("returned", "expected"), [(100, True), (99, True), (98, False)])
def test_q1_aggregate(tmp_path: Path, returned: int, expected: bool) -> None:
    # Arrange
    setup_run(tmp_path, 100, returned)
    # Act
    result = judge.judge(tmp_path)
    # Assert
    assert as_object(result["q1"])["pass"] is expected


def test_q1_subject_threshold() -> None:
    # Arrange
    truth = {"a": {str(i) for i in range(20)}, "b": {str(i) for i in range(1000)}}
    rows = tuple(pb.ReturnedRow(str(i), i) for i in range(18))
    rows_b = tuple(pb.ReturnedRow(str(i), i) for i in range(1000))

    def walk(address: str, values: tuple[pb.ReturnedRow, ...]) -> pb.Walk:
        page = pb.PageRecord(address, 1, 0, 0, {}, 200, None, None, False, values, 0)
        return pb.Walk(address, 1, (page,))

    # Act
    result = judge.q1(truth, {(1, "a"): walk("a", rows), (1, "b"): walk("b", rows_b)})
    # Assert
    assert result["pass"] is False


def test_q2_detects_increase(tmp_path: Path) -> None:
    # Arrange
    setup_run(tmp_path, 2, 2, reverse=True)
    # Act
    result = judge.judge(tmp_path)
    # Assert
    assert as_object(result["q2"])["numerator"] == 1


def test_q3_nonterminal_is_unknown(tmp_path: Path) -> None:
    # Arrange
    setup_run(tmp_path, 1, 1, cursor="next")
    # Act
    result = judge.judge(tmp_path)
    # Assert
    assert (
        as_object(result["q3"])["denominator"],
        as_object(as_array(as_object(result["q3"])["subjects"])[0])["count"],
        as_object(as_array(as_object(result["q3"])["subjects"])[0])["age"],
    ) == (1, None, None)


def test_coverage_below_threshold(tmp_path: Path) -> None:
    # Arrange
    setup_run(tmp_path, 1, 1)
    (tmp_path / "status.jsonl").write_text(
        json.dumps({"boundary_time": T0}) + "\n" + json.dumps({"boundary_time": T0 + 71999}) + "\n"
    )
    # Act
    result = judge.judge(tmp_path)
    # Assert
    assert as_object(result["coverage"])["pass"] is False


def test_tampered_body_is_inconclusive(tmp_path: Path) -> None:
    # Arrange
    setup_run(tmp_path, 1, 1)
    next((tmp_path / "bodies").iterdir()).write_bytes(b"tampered")
    # Act
    result = judge.judge(tmp_path)
    # Assert
    assert result["verdict"] == "INCONCLUSIVE" and "mismatch" in as_text(
        as_array(result["reasons"])[0]
    )


def test_undecodable_body_is_inconclusive(tmp_path: Path) -> None:
    # Arrange
    setup_run(tmp_path, 1, 1, encoding="gzip")
    # Act
    result = judge.judge(tmp_path)
    # Assert
    assert result["verdict"] == "INCONCLUSIVE" and result["reasons"]


def test_invalid_history_end_is_incomplete(tmp_path: Path) -> None:
    # Arrange
    setup_run(tmp_path, 1, 1)
    record = json.loads((tmp_path / "requests.jsonl").read_text())
    record["query"] = [pair for pair in record["query"] if pair[0] != "end"]
    (tmp_path / "requests.jsonl").write_text(json.dumps(record) + "\n")
    # Act
    result = judge.judge(tmp_path)
    subject = as_object(as_array(as_object(result["q3"])["subjects"])[0])
    # Assert
    assert (subject["complete"], subject["age"], subject["count"]) == (False, None, None)


def test_complete_walk_reports_age_in_seconds(tmp_path: Path) -> None:
    # Arrange
    setup_run(tmp_path, 1, 1)
    # Act
    result = judge.judge(tmp_path)
    subject = as_object(as_array(as_object(result["q3"])["subjects"])[0])
    # Assert
    assert subject["age"] == 86000
