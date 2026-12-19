"""Offline process and receipt checks for the smoke runner."""

import multiprocessing
import signal
import time
from multiprocessing.synchronize import Event
from pathlib import Path

from scripts.e2e_smoke.counters import Counters
from scripts.e2e_smoke.run import build_summary, main, stop_at_deadline


def _ignore_interrupt(ready: Event) -> None:
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    ready.set()
    time.sleep(60)


def test_runner_kills_worker_that_ignores_interrupt() -> None:
    # Arrange / Act
    context = multiprocessing.get_context("fork")
    ready = context.Event()
    worker = context.Process(target=_ignore_interrupt, args=(ready,))

    stop_at_deadline(worker, 0.3)

    # Assert
    assert worker.exitcode == -signal.SIGKILL and ready.is_set()


def test_summary_reads_persisted_counts(tmp_path: Path) -> None:
    # Arrange / Act
    counters = Counters(tmp_path)
    counters.record("trades ingested")
    (tmp_path / "alert-000000.json").write_text("{}")

    summary = build_summary(tmp_path, 0)

    # Assert
    assert (summary["trades ingested"], summary["alerts captured"]) == (1, 1)


def test_summary_does_not_claim_clob_is_refused(tmp_path: Path) -> None:
    # Arrange / Act
    summary = build_summary(tmp_path, 0)

    # Assert
    assert "initial metadata sync fails" not in str(summary)


def test_runner_refuses_wrong_budget_before_creating_output(tmp_path: Path) -> None:
    # Arrange / Act
    import pytest

    directory = tmp_path / "output"
    # Assert
    with pytest.raises(ValueError, match="3500"):
        main(
            [
                "--output-dir",
                str(directory),
                "--authorization-reference",
                "test",
                "--request-budget",
                "1",
            ]
        )


def test_runner_refuses_existing_output_directory(tmp_path: Path) -> None:
    # Arrange / Act
    import pytest

    # Assert
    with pytest.raises(ValueError, match="output directory"):
        main(
            [
                "--output-dir",
                str(tmp_path),
                "--authorization-reference",
                "test",
                "--request-budget",
                "3500",
            ]
        )
