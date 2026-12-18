"""Offline, partial T027 judgment from byte-exact physical request receipts."""

import json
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
    return {"coverage": coverage(window), "q1": q1(truth, walks), "q2": q2(walks), "q3": q3(walks)}


def judge(directory: Path) -> Obj:
    receipt: Obj = {
        "coverage": None,
        "q1": None,
        "q2": None,
        "q3": None,
        "q4_q5": "not implemented",
        "verdict": "INCONCLUSIVE",
        "reasons": [],
    }
    try:
        receipt.update(load(directory))
    except (OSError, ValueError, TypeError, KeyError, IndexError, EOFError, zlib.error) as exc:
        receipt["reasons"] = [f"{type(exc).__name__}: {exc}"]
    return receipt
