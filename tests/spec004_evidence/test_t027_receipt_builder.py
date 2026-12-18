"""Offline receipt assembly retains artifact provenance and evidence gaps."""

import json
from pathlib import Path

from scripts.spec004_evidence.t027_budget import RequestBudget
from scripts.spec004_evidence.t027_cli import main


def test_receipt_command_preserves_frozen_inputs(tmp_path: Path) -> None:
    # Arrange
    RequestBudget(tmp_path, "capture", create=True)
    (tmp_path / "frame.json").write_text('["a", "b"]')
    (tmp_path / "sample.json").write_text('{"seed": 32520261218, "sample": ["b", "a"]}')
    (tmp_path / "plan.json").write_text('{"caps": {"b": 2}}')
    (tmp_path / "trades.jsonl").write_text("")
    (tmp_path / "status.jsonl").write_text("")
    manifest = {
        "authorization_reference": "owner decision",
        "request_budget": 23000,
        "tool_git_commit": "abc",
        "tool_files": ["plan.json"],
        "frame": "frame.json",
        "sample": "sample.json",
        "seed": 32520261218,
        "plans": ["plan.json"],
        "trades": "trades.jsonl",
        "status": "status.jsonl",
        "window_bounds": {"t0": 1, "t1": 86401},
        "proven_intervals": [[1, 2]],
        "lost_intervals": [],
    }
    (tmp_path / "manifest.json").write_text(json.dumps(manifest))
    # Act
    main(
        [
            "receipt",
            "--manifest",
            str(tmp_path / "manifest.json"),
            "--run-dir",
            str(tmp_path),
            "--out",
            str(tmp_path / "receipt.json"),
        ]
    )
    receipt = json.loads((tmp_path / "receipt.json").read_text())
    # Assert
    assert (
        receipt["frame"],
        receipt["ordered_sample"],
        receipt["plan_contents"],
        receipt["request_counts"],
        receipt["verdict_ceiling"],
    ) == (
        ["a", "b"],
        ["b", "a"],
        [{"caps": {"b": 2}}],
        {"capture": 0, "read1": 0, "read2": 0},
        "INCONCLUSIVE",
    )


def test_partial_receipt_is_inconclusive(tmp_path: Path) -> None:
    # Arrange
    (tmp_path / "manifest.json").write_text("{}")
    # Act
    main(
        [
            "receipt",
            "--manifest",
            str(tmp_path / "manifest.json"),
            "--run-dir",
            str(tmp_path),
            "--out",
            str(tmp_path / "receipt.json"),
        ]
    )
    receipt = json.loads((tmp_path / "receipt.json").read_text())
    # Assert
    assert receipt["verdict_ceiling"] == "INCONCLUSIVE" and receipt["verify_index"]
