"""CLI lifecycle stories (CLI-01..07, OPS-04, API-14) in a real subprocess on the real clock.

Each story runs ``python -m tests.stories._cli_child``: the real ``main()`` with the story's outer
boundaries, in its own process. The parent observes only what an operator or orchestrator sees:
HTTP on the bound port, the printed configuration, logs, signal handling, socket release, and the
exit code. Every wait is bounded by a named real-time budget.
"""

from __future__ import annotations

import os
import signal
import socket
import subprocess
import sys
import time
from collections.abc import Generator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path

import httpx
import pytest
from tests.stories._backends import StoryBackends, story_config
from tests.stories._cli_child import STARTUP_STALL_MARKER, STARTUP_STALL_SECONDS

story = pytest.mark.story
REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
STARTUP_BUDGET_SECONDS = 20.0
EXIT_BUDGET_SECONDS = 10.0
# SC-002: a terminal ingestion failure ends the process within 5 s; one 1 s poll interval is
# the longest the failure can wait to be observed after readiness.
TERMINAL_EXIT_BUDGET_SECONDS = 6.0
PLACEHOLDER_DATABASE_URL = "postgresql+psycopg://tracker:story@127.0.0.1:1/stories"


@dataclass
class CliRun:
    """One running CLI subprocess and where its streams go."""

    process: subprocess.Popen[bytes]
    port: int
    stdout: Path
    stderr: Path

    def output(self) -> str:
        return self.stdout.read_text() + self.stderr.read_text()

    def wait(self, budget: float) -> int:
        return self.process.wait(timeout=budget)


def free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port: int = probe.getsockname()[1]
        return port


def child_environment(backends: StoryBackends, tmp_path: Path, scenario: str) -> dict[str, str]:
    database_url = backends.database_url if backends.config == "services" else None
    return {
        "PATH": os.environ.get("PATH", ""),
        "PYTHONPATH": str(REPOSITORY_ROOT),
        "PYTHONUNBUFFERED": "1",
        "STORY_SCENARIO": scenario,
        "STORY_CONFIG": story_config(),
        "STORY_SQLITE": str(tmp_path / "cli-story.db"),
        "DATABASE_URL": database_url or PLACEHOLDER_DATABASE_URL,
        "REDIS_URL": backends.redis_url if backends.config == "services" else "redis://127.0.0.1:1",
        "POLYMARKET_TRADES_POLL_INTERVAL_SECONDS": "1",
        "LOG_LEVEL": "INFO",
    }


@contextmanager
def cli_run(
    backends: StoryBackends, tmp_path: Path, scenario: str, *args: str, port: int | None = None
) -> Generator[CliRun]:
    """Start the CLI child with ``args``; always kill it if the story did not end it."""
    port = port or free_port()
    stdout, stderr = tmp_path / f"{scenario}.out", tmp_path / f"{scenario}.err"
    with stdout.open("wb") as out, stderr.open("wb") as err:
        process = subprocess.Popen(
            [sys.executable, "-m", "tests.stories._cli_child", "--health-port", str(port), *args],
            cwd=tmp_path,
            env=child_environment(backends, tmp_path, scenario),
            stdout=out,
            stderr=err,
        )
    try:
        yield CliRun(process, port, stdout, stderr)
    finally:
        if process.poll() is None:
            process.kill()
        process.wait(timeout=EXIT_BUDGET_SECONDS)


def get(run: CliRun, path: str) -> httpx.Response | None:
    try:
        return httpx.get(f"http://127.0.0.1:{run.port}{path}", timeout=1.0)
    except httpx.TransportError:
        return None


def wait_until_ready(run: CliRun) -> httpx.Response:
    deadline = time.monotonic() + STARTUP_BUDGET_SECONDS
    while time.monotonic() < deadline:
        response = get(run, "/ready")
        if response is not None and response.status_code == 200:
            return response
        assert run.process.poll() is None, run.output()
        time.sleep(0.05)
    raise AssertionError(f"the CLI never became ready:\n{run.output()}")


def port_is_free(port: int) -> bool:
    try:
        with socket.create_server(("0.0.0.0", port)):
            return True
    except OSError:
        return False


@story("CLI-01.AC-1", "CLI-01.AC-2", "CLI-01.AC-3", "API-14.AC-3")
@pytest.mark.parametrize("stop_signal", [signal.SIGTERM, signal.SIGINT], ids=["sigterm", "sigint"])
def test_a_signal_stops_the_running_cli_cleanly_and_releases_its_port(
    story_backends: StoryBackends, tmp_path: Path, stop_signal: signal.Signals
) -> None:
    with cli_run(story_backends, tmp_path, "healthy") as run:
        ready = wait_until_ready(run)
        run.process.send_signal(stop_signal)
        code = run.wait(EXIT_BUDGET_SECONDS)

    assert ready.json()["components"] == {"database": "up", "redis": "up", "ingestion": "up"}
    assert code == 0, run.output()
    assert f"Health Port: {run.port}" in run.output()
    assert port_is_free(run.port)


def wait_for_output(run: CliRun, marker: str) -> None:
    deadline = time.monotonic() + STARTUP_BUDGET_SECONDS
    while time.monotonic() < deadline:
        if marker in run.output():
            return
        assert run.process.poll() is None, run.output()
        time.sleep(0.02)
    raise AssertionError(f"the CLI never printed {marker!r}:\n{run.output()}")


@story("CLI-01.AC-4")
@pytest.mark.parametrize("stop_signal", [signal.SIGTERM, signal.SIGINT], ids=["sigterm", "sigint"])
def test_a_signal_during_startup_stops_the_cli_cleanly_once_start_completes(
    story_backends: StoryBackends, tmp_path: Path, stop_signal: signal.Signals
) -> None:
    with cli_run(story_backends, tmp_path, "stalled-start") as run:
        wait_for_output(run, STARTUP_STALL_MARKER)
        signalled_at = time.monotonic()
        never_ready = get(run, "/ready") is None
        run.process.send_signal(stop_signal)
        code = run.wait(STARTUP_STALL_SECONDS + EXIT_BUDGET_SECONDS)
        elapsed = time.monotonic() - signalled_at

    output = run.output()
    assert never_ready
    assert code == 0, output
    assert elapsed < STARTUP_STALL_SECONDS + EXIT_BUDGET_SECONDS
    assert "Shutdown signal received, stopping pipeline..." in output
    assert "Pipeline failed" not in output
    assert port_is_free(run.port)


@story("OPS-04.AC-2", "CLI-02.AC-1")
def test_a_terminal_ingestion_failure_exits_one_promptly(
    story_backends: StoryBackends, tmp_path: Path
) -> None:
    with cli_run(story_backends, tmp_path, "terminal") as run:
        wait_until_ready(run)
        ready_at = time.monotonic()
        code = run.wait(TERMINAL_EXIT_BUDGET_SECONDS)
        elapsed = time.monotonic() - ready_at

    assert code == 1, run.output()
    assert elapsed < TERMINAL_EXIT_BUDGET_SECONDS
    assert "HTTP 401" in run.output()
    assert port_is_free(run.port)


@story("CLI-03.AC-1")
def test_recoverable_processing_errors_do_not_fail_a_graceful_shutdown(
    story_backends: StoryBackends, tmp_path: Path
) -> None:
    with cli_run(story_backends, tmp_path, "processing-errors") as run:
        wait_until_ready(run)
        last_error = wait_for_last_error(run)
        run.process.send_signal(signal.SIGTERM)
        code = run.wait(EXIT_BUDGET_SECONDS)

    assert last_error is not None
    assert code == 0, run.output()


def wait_for_last_error(run: CliRun) -> str | None:
    deadline = time.monotonic() + STARTUP_BUDGET_SECONDS
    while time.monotonic() < deadline:
        response = get(run, "/health")
        error = None if response is None else response.json()["last_error"]
        if error is not None:
            return str(error)
        time.sleep(0.05)
    return None


@story("CLI-04.AC-1")
def test_a_stop_that_overruns_the_shutdown_timeout_exits_one_within_the_bound(
    story_backends: StoryBackends, tmp_path: Path
) -> None:
    with cli_run(story_backends, tmp_path, "hanging-stop") as run:
        wait_until_ready(run)
        signalled_at = time.monotonic()
        run.process.send_signal(signal.SIGTERM)
        code = run.wait(EXIT_BUDGET_SECONDS)
        elapsed = time.monotonic() - signalled_at

    assert code == 1, run.output()
    assert elapsed < 5.0
    assert "exceeded the 1.0s shutdown timeout" in run.output()


@story("API-14.AC-4", "CLI-05.AC-1")
def test_an_occupied_health_port_fails_the_cli_with_an_actionable_error(
    story_backends: StoryBackends, tmp_path: Path
) -> None:
    with socket.create_server(("0.0.0.0", 0)) as occupant:
        port: int = occupant.getsockname()[1]
        with cli_run(story_backends, tmp_path, "healthy", port=port) as run:
            code = run.wait(EXIT_BUDGET_SECONDS)

    assert code == 1, run.output()
    assert f"Failed to bind health server on port {port}" in run.output()


@story("CLI-06.AC-1")
def test_an_out_of_range_health_port_is_a_configuration_error(
    story_backends: StoryBackends, tmp_path: Path
) -> None:
    with cli_run(story_backends, tmp_path, "healthy", "--health-port", "70000") as run:
        code = run.wait(EXIT_BUDGET_SECONDS)

    assert code == 2, run.output()
    assert "Port must be between 1 and 65535, got 70000" in run.output()
