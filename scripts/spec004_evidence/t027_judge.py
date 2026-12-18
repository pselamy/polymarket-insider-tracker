"""Offline T027 judgment from byte-exact physical request receipts."""

import hashlib
import json
import tempfile
import zlib
from dataclasses import replace
from datetime import datetime
from decimal import Decimal
from pathlib import Path

import httpx

from polymarket_insider_tracker.endpoints import OFFICIAL_V2_TRADES_URL
from scripts.spec004_evidence import t027_partb as pb
from scripts.spec004_evidence import t027_walk as tw
from scripts.spec004_evidence.json_shapes import Obj, as_array, as_int, as_object, as_text
from scripts.spec004_evidence.t027_receipts import decode_body, verify_index

SEED = 32520261218


def lines(path: Path) -> list[Obj]:
    return [as_object(json.loads(line)) for line in path.read_text().splitlines()]


def decoded(directory: Path, record: Obj) -> bytes | None:
    digest = record["body_sha256"]
    if digest is None:
        return None
    raw = (directory / "bodies" / as_text(digest)).read_bytes()
    encoding = record["content_encoding"]
    return decode_body(raw, None if encoding is None else as_text(encoding))


def parameters(record: Obj) -> dict[str, str]:
    pairs = [as_array(pair) for pair in as_array(record["query"])]
    result = {as_text(pair[0]): as_text(pair[1]) for pair in pairs}
    if len(result) != len(pairs):
        raise ValueError("duplicate query parameter")
    return result


def page(record: Obj, raw: bytes | None, number: int, end: int) -> pb.PageRecord:
    params = parameters(record)
    address = params["user"]
    read = 1 if record["phase"] == "read1" else 2
    timestamp = datetime.fromisoformat(as_text(record["started_utc"]).replace("Z", "+00:00"))
    item = tw.Page(address, read, number, timestamp.timestamp(), params | {"end": str(end)})
    outcome = record["outcome"]
    if isinstance(outcome, int) and raw is not None:
        response = httpx.Response(outcome, content=raw)
        tw.absorb(item, response, int(timestamp.timestamp()))
    else:
        item.error = str(record["error"] or outcome)
    item.params = params
    return pb.page_record(item.record())


def checked_page(record: Obj, raw: bytes | None, number: int, end: int) -> pb.PageRecord:
    item = page(record, raw, number, end)
    valid = (
        record["method"] == "GET"
        and record["url"] == OFFICIAL_V2_TRADES_URL
        and item.params.get("end") == str(end)
        and (number != 0 or item.params.get("limit") == "1000")
    )
    if not valid or record["error"] is not None:
        return replace(item, error="invalid request or recorded error")
    return item


def history(
    records: list[Obj], bodies: list[bytes | None], end: int
) -> dict[tuple[int, str], pb.Walk]:
    pages: list[pb.PageRecord] = []
    counts: dict[tuple[str, str], int] = {}
    for record, raw in zip(records, bodies, strict=True):
        if record["phase"] == "capture":
            continue
        params = parameters(record)
        key = (as_text(record["phase"]), params["user"])
        number = counts.get(key, 0)
        counts[key] = number + 1
        pages.append(checked_page(record, raw, number, end))
    return pb.walks_from(pages)


def coverage(window: pb.Window) -> Obj:
    end = max(window.t0, min(window.t1, window.proven_through))
    losses = sum(i.overlap(window.t0, end) for i in pb.merged(window.losses))
    seconds = end - window.t0 - losses
    return {
        "numerator": seconds,
        "denominator": 86400,
        "threshold": 72000,
        "pass": seconds >= 72000,
        "t0": window.t0,
        "t1": window.t1,
        "proven_through": window.proven_through,
        "losses": [[i.start, i.end] for i in window.losses],
    }


def q1_subject(address: str, truth: set[str], walks: dict[tuple[int, str], pb.Walk]) -> Obj:
    walk = walks.get((1, address))
    found: set[str] = set() if walk is None else walk.identities()
    matched = len(truth & found)
    return {
        "address": address,
        "numerator": matched,
        "denominator": len(truth),
        "unmatched": sorted(truth - found),
        "pass": None if not truth else Decimal(matched) / len(truth) >= pb.Q1_PER_ADDRESS,
    }


def q1(truth: dict[str, set[str]], walks: dict[tuple[int, str], pb.Walk]) -> Obj:
    subjects = [q1_subject(address, identities, walks) for address, identities in truth.items()]
    numerator = sum(as_int(item["numerator"]) for item in subjects)
    denominator = sum(as_int(item["denominator"]) for item in subjects)
    passed = bool(denominator) and Decimal(numerator) / denominator >= pb.Q1_AGGREGATE
    return {
        "numerator": numerator,
        "denominator": denominator,
        "pass": passed and all(item["pass"] is not False for item in subjects),
        "subjects": subjects,
    }


def q2_walk(walk: pb.Walk) -> Obj:
    rows = walk.rows()
    pairs = zip(rows, rows[1:], strict=False)
    violations = [
        {"previous": [a.identity, a.ts], "current": [b.identity, b.ts]}
        for a, b in pairs
        if a.ts < b.ts
    ]
    return {
        "address": walk.address,
        "read": walk.read,
        "numerator": len(violations),
        "denominator": max(0, len(rows) - 1),
        "violations": violations,
        "rows": [[row.identity, row.ts] for row in rows],
        "duplicates": walk.duplicate_rows(),
    }


def q2(walks: dict[tuple[int, str], pb.Walk]) -> Obj:
    subjects = [q2_walk(walk) for walk in walks.values()]
    numerator = sum(as_int(item["numerator"]) for item in subjects)
    return {
        "numerator": numerator,
        "denominator": sum(as_int(i["denominator"]) for i in subjects),
        "pass": numerator == 0,
        "subjects": subjects,
    }


def q3_walk(walk: pb.Walk) -> Obj:
    result = pb.classify(walk)
    last = walk.pages[-1]
    return {
        "address": walk.address,
        "read": walk.read,
        "complete": result.complete,
        "reason": pb.failed_check(walk),
        "age": None if result.earliest is None else walk.started_at - result.earliest[0],
        "count": result.trade_count,
        "final_cursor": last.next_cursor,
        "has_more": last.has_more,
    }


def q3(walks: dict[tuple[int, str], pb.Walk]) -> Obj:
    subjects = [q3_walk(walk) for walk in walks.values()]
    incomplete = [item for item in subjects if not item["complete"]]
    correct = sum(item["age"] is None and item["count"] is None for item in incomplete)
    return {
        "numerator": correct,
        "denominator": len(incomplete),
        "pass": correct == len(incomplete),
        "subjects": subjects,
    }


def frozen_inputs(directory: Path, trades: list[pb.CapturedTrade], window: pb.Window) -> list[str]:
    frame = as_array(json.loads((directory / "frame.json").read_text()))
    sample_doc = as_object(json.loads((directory / "sample.json").read_text()))
    sample = [as_text(item) for item in as_array(sample_doc["sample"])]
    recomputed = pb.frame(trades, window)
    if frame != recomputed or sample != pb.draw_sample(recomputed, SEED):
        raise ValueError("frozen frame or sample differs from capture")
    if as_int(sample_doc["seed"]) != SEED:
        raise ValueError("incorrect sample seed")
    return sample


def check_plan(directory: Path, truth: dict[str, set[str]]) -> None:
    plan = as_object(json.loads((directory / "plan.json").read_text()))
    caps = {address: max(2, (len(items) + 999) // 1000 + 1) for address, items in truth.items()}
    if as_object(plan["caps"]) != caps:
        raise ValueError("frozen plan differs from capture")


def commitments(directory: Path) -> Obj:
    receipt = as_object(json.loads((directory / "receipt.json").read_text()))
    files = {
        "frame_file": "frame.json",
        "sample_file": "sample.json",
        "trades": "trades.jsonl",
        "status": "status.jsonl",
    }
    for key, name in files.items():
        check_commitment(directory / name, receipt[key])
    plans = as_array(receipt["plans"])
    if len(plans) != 1:
        raise ValueError("expected one committed plan")
    check_commitment(directory / "plan.json", plans[0])
    sample = as_object(json.loads((directory / "sample.json").read_text()))
    if (
        receipt["frame"] != json.loads((directory / "frame.json").read_text())
        or receipt["seed"] != sample["seed"]
        or receipt["ordered_sample"] != sample["sample"]
        or receipt["plan_contents"] != [json.loads((directory / "plan.json").read_text())]
    ):
        raise ValueError("receipt frozen contents mismatch")
    if receipt["verdict_ceiling"] not in ("PASS", "INCONCLUSIVE"):
        raise ValueError("invalid verdict ceiling")
    return receipt


def check_commitment(path: Path, value: object) -> None:
    commitment = as_object(value)
    if hashlib.sha256(path.read_bytes()).hexdigest() != as_text(commitment["sha256"]):
        raise ValueError(f"commitment mismatch: {path.name}")


def address_results(
    truth: dict[str, set[str]], walks: dict[tuple[int, str], pb.Walk]
) -> list[pb.AddressResult]:
    return [
        pb.address_result(address, identities, walks)
        for address, identities in truth.items()
        if (1, address) in walks
    ]


def q4_subject(result: pb.AddressResult) -> Obj:
    return {
        "address": result.address,
        "gap_seconds": result.read_gap_seconds,
        "measured": result.q4_measured(),
        "pass": result.stable() if result.q4_measured() else None,
    }


def q4(truth: dict[str, set[str]], walks: dict[tuple[int, str], pb.Walk]) -> Obj:
    subjects = [
        q4_subject(result) for result in address_results(truth, walks) if result.q4_population()
    ]
    numerator = sum(item["pass"] is True for item in subjects)
    return {
        "numerator": numerator,
        "denominator": len(subjects),
        "pass": all(item["pass"] is not False for item in subjects),
        "subjects": subjects,
        "limitation": "empty complete-history population" if not subjects else None,
    }


def q5_subject(result: pb.AddressResult) -> Obj:
    return {
        "address": result.address,
        "k": result.truth,
        "count": result.read1.trade_count,
        "violation": result.boundary_violation(pb.B_DEFAULT),
    }


def replay_results(walks: dict[tuple[int, str], pb.Walk]) -> list[pb.ReplayResult]:
    first = next((walk.pages[0] for (read, _), walk in walks.items() if read == 1), None)
    return [] if first is None else pb.q5a(first, pb.B_DEFAULT)


def replay_document(case: pb.ReplayResult) -> Obj:
    return {
        "name": case.name,
        "complete": case.complete,
        "low_activity": case.low_activity,
        "pass": case.holds,
    }


def replay_passed(replay: list[pb.ReplayResult]) -> bool:
    return bool(replay) and all(case.holds for case in replay)


def boundary_subjects(
    truth: dict[str, set[str]], walks: dict[tuple[int, str], pb.Walk]
) -> list[Obj]:
    return [
        q5_subject(result)
        for result in address_results(truth, walks)
        if result.q5b_population(pb.B_DEFAULT)
    ]


def q5(truth: dict[str, set[str]], walks: dict[tuple[int, str], pb.Walk]) -> Obj:
    replay = replay_results(walks)
    subjects = boundary_subjects(truth, walks)
    violations = sum(item["violation"] is True for item in subjects)
    return {
        "pass": replay_passed(replay) and violations == 0,
        "replay": [replay_document(case) for case in replay],
        "numerator": violations,
        "denominator": len(subjects),
        "subjects": subjects,
        "limitation": "empty live boundary population" if not subjects else None,
    }


def verdict(result: Obj, ceiling: str) -> tuple[str, list[str]]:
    failures = [
        key for key in ("q1", "q2", "q3", "q4", "q5") if as_object(result[key])["pass"] is not True
    ]
    reasons = [f"{key.upper()} failed" for key in failures]
    limitation = coverage_limitation(result, ceiling)
    if limitation:
        return "INCONCLUSIVE", [limitation, *reasons]
    return failed_or_passed(reasons)


def coverage_limitation(result: Obj, ceiling: str) -> str | None:
    subjects = as_array(as_object(result["q4"])["subjects"])
    if as_int(result["active_queried"]) < pb.MIN_ACTIVE:
        return "fewer than 50 active addresses with a served read 1"
    if not subjects or any(as_object(item)["measured"] is not True for item in subjects):
        return "Q4 coverage not met"
    if as_object(result["coverage"])["pass"] is not True:
        return "coverage below threshold"
    if ceiling == "INCONCLUSIVE":
        return "receipt verdict ceiling is INCONCLUSIVE"
    return None


def failed_or_passed(reasons: list[str]) -> tuple[str, list[str]]:
    if reasons:
        return "FAIL", reasons
    return "PASS", ["coverage and Q1–Q5 passed; commitments and request index verified"]


def load(directory: Path) -> Obj:
    errors = verify_index(directory)
    if errors:
        raise ValueError("; ".join(errors))
    records = lines(directory / "requests.jsonl")
    bodies = [decoded(directory, record) for record in records]
    window = pb.window_from(lines(directory / "status.jsonl"))
    trades = [pb.captured_trade(item) for item in lines(directory / "trades.jsonl")]
    sample = frozen_inputs(directory, trades, window)
    truth = pb.ground_truth(trades, window, sample)
    check_plan(directory, truth)
    walks = history(records, bodies, window.t1 + 1)
    return {
        "active_queried": sum(item.q1_eligible() for item in address_results(truth, walks)),
        "coverage": coverage(window),
        "q1": q1(truth, walks),
        "q2": q2(walks),
        "q3": q3(walks),
        "q4": q4(truth, walks),
        "q5": q5(truth, walks),
    }


def judge(directory: Path) -> Obj:
    receipt: Obj = {
        "active_queried": None,
        "legacy_agrees": None,
        "coverage": None,
        "q1": None,
        "q2": None,
        "q3": None,
        "q4": None,
        "q5": None,
        "verdict": "INCONCLUSIVE",
        "reasons": [],
    }
    try:
        committed = commitments(directory)
        receipt.update(load(directory))
        receipt["verdict"], receipt["reasons"] = verdict(
            receipt, as_text(committed["verdict_ceiling"])
        )
        receipt["legacy_agrees"] = legacy_verdict(directory) == receipt["verdict"]
    except (OSError, ValueError, TypeError, KeyError, IndexError, EOFError, zlib.error) as exc:
        receipt["verdict"] = "INCONCLUSIVE"
        receipt["reasons"] = [f"{type(exc).__name__}: {exc}"]
    return receipt


def legacy_verdict(directory: Path) -> str:
    """Run the existing CLI judge on equivalent decoded physical records."""
    from scripts.spec004_evidence import t027_cli

    records = lines(directory / "requests.jsonl")
    window = pb.window_from(lines(directory / "status.jsonl"))
    walks = history(records, [decoded(directory, item) for item in records], window.t1 + 1)
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        sample = root / "sample.json"
        pages = root / "walks.jsonl"
        output = root / "legacy.json"
        sample.write_text(json.dumps(t027_cli.sample_document(directory, SEED)))
        pages.write_text(
            "".join(
                json.dumps(legacy_page(page)) + "\n"
                for walk in walks.values()
                for page in walk.pages
            )
        )
        t027_cli.main(
            [
                "judge",
                "--capture",
                str(directory),
                "--sample",
                str(sample),
                "--walks",
                str(pages),
                "--plan",
                str(directory / "plan.json"),
                "--out",
                str(output),
            ]
        )
        return as_text(as_object(json.loads(output.read_text()))["verdict"])


def legacy_page(page: pb.PageRecord) -> Obj:
    return {
        "address": page.address,
        "read": page.read,
        "page": page.page,
        "requested_at": page.requested_at,
        "params": dict(page.params),
        "status": page.status,
        "error": page.error,
        "next_cursor": page.next_cursor,
        "has_more": page.has_more,
        "rows": [[row.identity, row.ts] for row in page.rows],
        "invalid_rows": page.invalid_rows,
    }
