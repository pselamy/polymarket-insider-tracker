"""Offline judgment of synthetic physical receipts."""

import hashlib
import json
import tempfile
from datetime import UTC, datetime
from pathlib import Path

import pytest
from hypothesis import given
from hypothesis import strategies as st
from scripts.spec004_evidence import t027_judge as judge
from scripts.spec004_evidence import t027_partb as pb
from scripts.spec004_evidence import t027_receipt_builder
from scripts.spec004_evidence.json_shapes import Obj, as_array, as_object, as_text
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
    wallet: int = 7,
    reverse: bool = False,
    cursor: str | None = None,
    encoding: str | None = None,
) -> None:
    address = synthetic_wallet(wallet)
    RequestBudget(path, "capture", create=True)
    rows = [
        v2_row(trade_row(timestamp=T0 + 4000 + n, transaction=n, wallet=wallet))
        for n in range(count)
    ]
    captured = [
        {
            "identity": identity(row),
            "wallet": address,
            "notional": "5",
            "ts": row["timestamp"],
        }
        for row in rows
    ]
    captured.append({"identity": "frame", "wallet": address, "notional": "1000", "ts": T0 + 1})
    (path / "trades.jsonl").write_text("".join(json.dumps(item) + "\n" for item in captured))
    (path / "status.jsonl").write_text(
        json.dumps({"boundary_time": T0}) + "\n" + json.dumps({"boundary_time": T0 + 86400}) + "\n"
    )
    (path / "frame.json").write_text(json.dumps([address]))
    (path / "sample.json").write_text(json.dumps({"sample": [address], "seed": judge.SEED}))
    (path / "plan.json").write_text(json.dumps({"caps": {address: 2}}))
    selected = rows[:returned]
    if not reverse:
        selected.reverse()
    body = json.dumps(v2_envelope(selected, next_cursor=cursor)).encode()
    digest = hashlib.sha256(body).hexdigest()
    (path / "bodies").mkdir()
    (path / "bodies" / digest).write_bytes(body)
    started = datetime.fromtimestamp(T0 + 90000, UTC).isoformat()
    params = {
        "user": address,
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
    commit_inputs(path)


def commit_inputs(path: Path, ceiling: str = "PASS") -> None:
    manifest = {
        "frame": "frame.json",
        "sample": "sample.json",
        "seed": judge.SEED,
        "plans": ["plan.json"],
        "trades": "trades.jsonl",
        "status": "status.jsonl",
    }
    manifest_path = path / "manifest.json"
    manifest_path.write_text(json.dumps(manifest))
    receipt = t027_receipt_builder.build(manifest_path, path)
    receipt["verdict_ceiling"] = ceiling
    (path / "receipt.json").write_text(json.dumps(receipt))


def add_read2(path: Path, *, change: bool = False) -> None:
    import sqlite3

    record = json.loads((path / "requests.jsonl").read_text())
    if change:
        body = json.dumps(v2_envelope([])).encode()
        digest = hashlib.sha256(body).hexdigest()
        (path / "bodies" / digest).write_bytes(body)
        record["body_sha256"] = digest
        record["body_length"] = len(body)
    record["phase"] = "read2"
    record["started_utc"] = datetime.fromtimestamp(T0 + 93600, UTC).isoformat()
    with (path / "requests.jsonl").open("a") as output:
        output.write(json.dumps(record) + "\n")
    with sqlite3.connect(path / "request-budget.sqlite3") as db:
        db.execute("INSERT INTO attempts VALUES (?, ?)", ("read2", T0 + 93600))


def expand_population(path: Path) -> None:
    import sqlite3

    for number in range(8, 57):
        sub = path / str(number)
        sub.mkdir()
        setup_run(sub, 1, 1, wallet=number)
        with (path / "trades.jsonl").open("a") as output:
            output.write((sub / "trades.jsonl").read_text())
        record = json.loads((sub / "requests.jsonl").read_text())
        started = T0 + 90000 + number
        record["started_utc"] = datetime.fromtimestamp(started, UTC).isoformat()
        with (path / "requests.jsonl").open("a") as output:
            output.write(json.dumps(record) + "\n")
        for body in (sub / "bodies").iterdir():
            (path / "bodies" / body.name).write_bytes(body.read_bytes())
        with sqlite3.connect(path / "request-budget.sqlite3") as db:
            db.execute("INSERT INTO attempts VALUES (?, ?)", ("read1", started))
    trades = [
        pb.captured_trade(json.loads(line))
        for line in (path / "trades.jsonl").read_text().splitlines()
    ]
    window = pb.window_from(
        [json.loads(line) for line in (path / "status.jsonl").read_text().splitlines()]
    )
    frame = pb.frame(trades, window)
    (path / "frame.json").write_text(json.dumps(frame))
    (path / "sample.json").write_text(
        json.dumps({"sample": pb.draw_sample(frame, judge.SEED), "seed": judge.SEED})
    )
    (path / "plan.json").write_text(json.dumps({"caps": dict.fromkeys(frame, 2)}))
    commit_inputs(path)


def add_population_read2(path: Path, *, change: bool = False) -> None:
    import sqlite3

    records = [json.loads(line) for line in (path / "requests.jsonl").read_text().splitlines()]
    for index, record in enumerate(records):
        if change:
            body = json.dumps(v2_envelope([])).encode()
            digest = hashlib.sha256(body).hexdigest()
            (path / "bodies" / digest).write_bytes(body)
            record["body_sha256"] = digest
            record["body_length"] = len(body)
        started = T0 + 93660 + index
        record["phase"] = "read2"
        record["started_utc"] = datetime.fromtimestamp(started, UTC).isoformat()
        with (path / "requests.jsonl").open("a") as output:
            output.write(json.dumps(record) + "\n")
        with sqlite3.connect(path / "request-budget.sqlite3") as db:
            db.execute("INSERT INTO attempts VALUES (?, ?)", ("read2", started))


def test_synthetic_pass(tmp_path: Path) -> None:
    # Arrange
    setup_run(tmp_path, 5, 5)
    expand_population(tmp_path)
    add_population_read2(tmp_path)
    # Act
    result = judge.judge(tmp_path)
    # Assert
    assert result["verdict"] == "PASS"


def test_q4_failure(tmp_path: Path) -> None:
    # Arrange
    setup_run(tmp_path, 5, 5)
    expand_population(tmp_path)
    add_population_read2(tmp_path, change=True)
    # Act
    result = judge.judge(tmp_path)
    # Assert
    assert result["verdict"] == "FAIL" and as_object(result["q4"])["numerator"] == 0


def test_q5_failure(tmp_path: Path) -> None:
    # Arrange
    setup_run(tmp_path, 5, 4)
    expand_population(tmp_path)
    add_population_read2(tmp_path)
    # Act
    result = judge.judge(tmp_path)
    # Assert
    assert result["verdict"] == "FAIL" and as_object(result["q5"])["numerator"] == 1


def test_commitment_mismatch(tmp_path: Path) -> None:
    # Arrange
    setup_run(tmp_path, 5, 5)
    (tmp_path / "trades.jsonl").write_text((tmp_path / "trades.jsonl").read_text() + " ")
    # Act
    result = judge.judge(tmp_path)
    # Assert
    assert result["verdict"] == "INCONCLUSIVE" and "commitment mismatch" in str(result["reasons"])


def test_inconclusive_ceiling(tmp_path: Path) -> None:
    # Arrange
    setup_run(tmp_path, 5, 5)
    add_read2(tmp_path)
    commit_inputs(tmp_path, "INCONCLUSIVE")
    # Act
    result = judge.judge(tmp_path)
    # Assert
    assert result["verdict"] == "INCONCLUSIVE"


@given(
    st.sampled_from(
        [
            "receipt.json",
            "frame.json",
            "sample.json",
            "plan.json",
            "trades.jsonl",
            "status.jsonl",
            "requests.jsonl",
            "request-budget.sqlite3",
        ]
    )
)
def test_missing_required_input_never_passes(name: str) -> None:
    # Arrange
    with tempfile.TemporaryDirectory() as directory:
        path = Path(directory)
        setup_run(path, 5, 5)
        add_read2(path)
        (path / name).unlink()
        # Act
        result = judge.judge(path)
    # Assert
    assert result["verdict"] != "PASS"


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
    commit_inputs(tmp_path)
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


@pytest.mark.parametrize(("count", "expected"), [(49, "INCONCLUSIVE"), (50, "PASS")])
def test_minimum_served_active_population(count: int, expected: str) -> None:
    # Arrange
    result: Obj = {key: {"pass": True} for key in ("coverage", "q1", "q2", "q3", "q4", "q5")}
    result["active_queried"] = count
    result["q4"] = {"pass": True, "subjects": [{"measured": True, "pass": True}]}
    # Act
    outcome, _ = judge.verdict(result, "PASS")
    # Assert
    assert outcome == expected


def test_unmeasured_q4_is_inconclusive() -> None:
    # Arrange
    result: Obj = {key: {"pass": True} for key in ("coverage", "q1", "q2", "q3", "q4", "q5")}
    result["active_queried"] = 50
    result["q4"] = {"pass": None, "subjects": [{"measured": False, "pass": None}]}
    # Act
    outcome, reasons = judge.verdict(result, "PASS")
    # Assert
    assert outcome == "INCONCLUSIVE" and "Q4 coverage not met" in reasons


@pytest.mark.parametrize(
    ("kind", "expected"), [("pass", "PASS"), ("fail", "FAIL"), ("inconclusive", "INCONCLUSIVE")]
)
def test_legacy_judge_agrees(tmp_path: Path, kind: str, expected: str) -> None:
    # Arrange
    setup_run(tmp_path, 5, 5)
    expand_population(tmp_path)
    if kind != "inconclusive":
        add_population_read2(tmp_path, change=kind == "fail")
    # Act
    result = judge.judge(tmp_path)
    # Assert
    assert (result["verdict"], result["legacy_agrees"]) == (expected, True)
