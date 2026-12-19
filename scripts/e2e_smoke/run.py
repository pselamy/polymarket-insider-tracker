"""Offline-tested entry point for a separately authorized bounded smoke run."""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import multiprocessing
import os
import signal
import time
from collections.abc import Sequence
from multiprocessing.process import BaseProcess
from pathlib import Path
from typing import Protocol

from scripts.e2e_smoke.counters import Counters
from scripts.e2e_smoke.options import parse_authorization
from scripts.e2e_smoke.receipt import request_summary
from scripts.e2e_smoke.worker import run_worker

from polymarket_insider_tracker.config import Settings


class FailureFlag(Protocol):
    value: int


def _worker(directory: Path, seconds: float, counter_failure: FailureFlag) -> None:
    signal.setitimer(signal.ITIMER_REAL, seconds)

    def mark_failure() -> None:
        counter_failure.value = 1

    asyncio.run(run_worker(Settings(), directory, mark_failure))


def stop_at_deadline(process: BaseProcess, seconds: float) -> None:
    deadline = time.monotonic() + seconds
    process.start()
    try:
        grace = min(1.0, seconds / 10)
        process.join(max(0.0, deadline - time.monotonic() - grace))
        if process.is_alive() and process.pid is not None:
            with contextlib.suppress(ProcessLookupError):
                os.kill(process.pid, signal.SIGINT)
        process.join(max(0.0, deadline - time.monotonic()))
    finally:
        if process.is_alive():
            process.kill()
        process.join()


def build_summary(directory: Path, exitcode: int | None) -> dict[str, object]:
    result: dict[str, object] = {
        "worker exit code": exitcode,
        "limitations": [
            "CLOB is refused: initial metadata sync fails and cancels the first Gamma refresh; "
            "scored alerts are not established by this harness."
        ],
    }
    if (directory / "attempts.sqlite3").exists():
        result["requests"] = request_summary(directory)
    if (directory / "pipeline.sqlite3").exists():
        result.update(Counters.summary(directory))
    result["alerts captured"] = len(list(directory.glob("alert-*.json")))
    return result


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(add_help=False)
    parser.add_argument("--output-dir", type=Path, required=True)
    args, remainder = parser.parse_known_args(argv)
    authorization = parse_authorization(remainder)
    directory: Path = args.output_dir
    if directory.exists():
        raise ValueError("output directory must not already exist")
    seconds = authorization.minutes * 60
    context = multiprocessing.get_context("spawn")
    counter_failure = context.RawValue("b", 0)
    process = context.Process(target=_worker, args=(directory, seconds, counter_failure))
    stop_at_deadline(process, seconds)
    if directory.exists():
        receipt = build_summary(directory, process.exitcode)
        receipt["authorization reference"] = authorization.reference
        receipt["counter write failed"] = bool(counter_failure.value)
        (directory / "summary.json").write_text(json.dumps(receipt, indent=2) + "\n")
    return 0 if process.exitcode == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
