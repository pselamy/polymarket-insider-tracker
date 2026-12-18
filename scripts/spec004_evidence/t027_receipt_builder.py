"""Build a partial, independently inspectable T027 run receipt offline.

The manifest identifies frozen artifacts and the revision used during collection; it is
not an authorization or an independent judgment. Paths are relative to the manifest.

Manifest fields: authorization_reference, request_budget, tool_git_commit, tool_files
(list of paths), frame and sample (JSON paths), seed, plans (JSON paths), trades and
status (JSONL paths), window_bounds, proven_intervals and lost_intervals. Request
details remain in the hashed index and bodies under the run directory.
"""

import hashlib
import json
import sqlite3
from pathlib import Path

from scripts.spec004_evidence.json_shapes import Obj, as_object, is_array, is_object
from scripts.spec004_evidence.t027_budget import LEDGER
from scripts.spec004_evidence.t027_receipts import verify_index


def artifact(base: Path, value: object) -> Obj | None:
    if not isinstance(value, str) or not value:
        return None
    path = base / value
    try:
        data = path.read_bytes()
    except OSError:
        return None
    return {"path": str(path), "sha256": hashlib.sha256(data).hexdigest()}


def document(base: Path, value: object) -> tuple[object, Obj | None]:
    if not isinstance(value, str) or not value:
        return None, None
    path = base / value
    try:
        data = path.read_bytes()
    except OSError:
        return None, None
    item: Obj = {"path": str(path), "sha256": hashlib.sha256(data).hexdigest()}
    try:
        return json.loads(data), item
    except (UnicodeDecodeError, ValueError):
        return None, item


def artifacts(base: Path, value: object) -> list[Obj | None]:
    if not is_array(value):
        return []
    return [artifact(base, entry) for entry in value]


def counts(directory: Path) -> Obj | None:
    try:
        with sqlite3.connect(f"file:{directory / LEDGER}?mode=ro", uri=True) as db:
            rows = dict(db.execute("SELECT phase, COUNT(*) FROM attempts GROUP BY phase"))
    except sqlite3.Error:
        return None
    return {phase: rows.get(phase, 0) for phase in ("capture", "read1", "read2")}


def incomplete_list(value: object) -> bool:
    return not is_array(value) or not value or any(item is None for item in value)


def missing_fields(receipt: Obj) -> list[str]:
    required = (
        "authorization_reference",
        "request_budget",
        "tool_git_commit",
        "tool_files",
        "frame",
        "frame_file",
        "seed",
        "ordered_sample",
        "sample_file",
        "plans",
        "plan_contents",
        "trades",
        "status",
        "window_bounds",
        "proven_intervals",
        "lost_intervals",
        "request_counts",
        "request_index",
        "judge",
        "per_subject_results",
        "q1_q5_results",
        "exclusions",
        "deviations",
        "stop_reason",
        "verdict",
    )
    missing = [key for key in required if receipt[key] is None]
    for key in ("tool_files", "plans", "plan_contents"):
        value = receipt[key]
        if incomplete_list(value):
            missing.append(key)
    return missing


def ordered_sample(value: object) -> object:
    return value.get("sample") if is_object(value) else value


def plan_documents(base: Path, plans: object) -> list[tuple[object, Obj | None]]:
    return [document(base, p) for p in plans] if is_array(plans) else []


def build(manifest_path: Path, run_dir: Path) -> Obj:
    try:
        manifest = as_object(json.loads(manifest_path.read_text()))
    except (OSError, ValueError, TypeError):
        manifest = {}
    base = manifest_path.parent
    frame, frame_file = document(base, manifest.get("frame"))
    sample, sample_file = document(base, manifest.get("sample"))
    sample = ordered_sample(sample)
    plans = manifest.get("plans")
    tool_files = manifest.get("tool_files")
    plan_data = plan_documents(base, plans)
    receipt: Obj = {
        "authorization_reference": manifest.get("authorization_reference"),
        "request_budget": manifest.get("request_budget"),
        "tool_git_commit": manifest.get("tool_git_commit"),
        "tool_files": artifacts(base, tool_files),
        "frame": frame,
        "frame_file": frame_file,
        "seed": manifest.get("seed"),
        "ordered_sample": sample,
        "sample_file": sample_file,
        "plans": [item for _, item in plan_data],
        "plan_contents": [content for content, _ in plan_data],
        "trades": artifact(base, manifest.get("trades")),
        "status": artifact(base, manifest.get("status")),
        "window_bounds": manifest.get("window_bounds"),
        "proven_intervals": manifest.get("proven_intervals"),
        "lost_intervals": manifest.get("lost_intervals"),
        "request_counts": counts(run_dir),
        "verify_index": verify_index(run_dir),
        "request_index": artifact(run_dir, "requests.jsonl"),
        "judge": None,
        "per_subject_results": None,
        "q1_q5_results": None,
        "exclusions": None,
        "deviations": None,
        "stop_reason": None,
        "verdict": None,
        "verdict_ceiling": "INCONCLUSIVE",
        "limitations": ["Independent Q1–Q5 judgment and completeness verification are pending."],
    }
    receipt["missing_fields"] = missing_fields(receipt)
    return receipt
