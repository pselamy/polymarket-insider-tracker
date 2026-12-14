#!/usr/bin/env python3
"""Certify the story registry from executed pytest results in one configuration.

``hermetic`` runs with service configuration removed (SQLite + fakeredis behind the production
assembly); ``services`` requires ``RUN_SERVICE_TESTS=1``, ``DATABASE_URL`` and ``REDIS_URL`` and
runs the same stories on real PostgreSQL and Redis, never falling back to a fake. The JUnit report
is redacted before it is written to ``--junit-dir`` (default ``$STORY_JUNIT_DIR``, else a fresh
temporary directory). Exit status: 0 certified; 1 a story or certification rule failed; 2 a
prerequisite is missing.

Selection cannot be inherited: ``PYTEST_ADDOPTS`` and ``PYTEST_PLUGINS`` are removed from every
pytest child, and a ``PYTEST_ADDOPTS`` that tries to select, deselect, stop early or rewrite
collection (``-k``, ``-m``, ``--deselect``, ``-x``, ``--lf``, ``-o`` ...) fails the gate outright.
Certification compares the executed JUnit cases against an independent, unfiltered
``pytest --collect-only`` inventory with full parameterized node IDs: ``executed == collected``.
"""

from __future__ import annotations

import argparse
import os
import runpy
import shlex
import subprocess
import sys
import tempfile
import xml.etree.ElementTree as ElementTree
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path

_sibling_imports = runpy.run_path(str(Path(__file__).with_name("_entry_bootstrap.py")))[
    "sibling_imports"
]
with _sibling_imports(globals(), "_polymarket_story_gate"):
    from ._story_registry import (
        Certification,
        ConfigName,
        certify,
        load_matrix,
        parse_collection,
        parse_junit,
        render,
    )
    from ._story_registry import selected_test_ids as selected_test_ids
    from ._verify_redaction import redact_text

REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
MATRIX_PATH = REPOSITORY_ROOT / "specs" / "story-matrix.json"
PREREQUISITE_EXIT_CODE = 2
SERVICE_KEYS = ("DATABASE_URL", "REDIS_URL")
SELECTION_EXIT_CODE = 1
INHERITED_PYTEST_KEYS = ("PYTEST_ADDOPTS", "PYTEST_PLUGINS")
# Options that select, deselect, stop early, or change what or how pytest collects and reports.
SELECTION_FLAGS = (
    "-k",
    "-m",
    "-x",
    "-o",
    "-c",
    "-p",
    "--deselect",
    "--ignore",
    "--ignore-glob",
    "--lf",
    "--last-failed",
    "--ff",
    "--failed-first",
    "--nf",
    "--new-first",
    "--sw",
    "--stepwise",
    "--sw-skip",
    "--stepwise-skip",
    "--exitfirst",
    "--maxfail",
    "--co",
    "--collect-only",
    "--collectonly",
    "--override-ini",
    "--runxfail",
    "--pyargs",
    "--rootdir",
    "--confcutdir",
    "--noconftest",
    "--continue-on-collection-errors",
)
_PYTEST_BASE = ("-m", "pytest", "-p", "no:cacheprovider", "-o", "addopts=")


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Certify the story registry from executed results."
    )
    parser.add_argument("--config", choices=("hermetic", "services"), required=True)
    parser.add_argument("--junit-dir", type=Path, default=None)
    return parser


def _hermetic_problem(environment: Mapping[str, str]) -> str | None:
    if environment.get("RUN_SERVICE_TESTS") != "1":
        return None
    return "hermetic stories require RUN_SERVICE_TESTS to be unset"


def _services_problem(environment: Mapping[str, str]) -> str | None:
    present = all(environment.get(key) for key in SERVICE_KEYS)
    if environment.get("RUN_SERVICE_TESTS") == "1" and present:
        return None
    return f"services stories require RUN_SERVICE_TESTS=1 and {', '.join(SERVICE_KEYS)}"


_PREREQUISITES: dict[str, Callable[[Mapping[str, str]], str | None]] = {
    "hermetic": _hermetic_problem,
    "services": _services_problem,
}


def prerequisite_problem(config: str, environment: Mapping[str, str]) -> str | None:
    """Why ``config`` cannot be certified in ``environment``, or ``None``."""
    return _PREREQUISITES[config](environment)


def _selects(token: str) -> bool:
    flag = token.split("=", 1)[0]
    short_attached = len(token) > 2 and not token.startswith("--") and token[:2] in SELECTION_FLAGS
    return flag in SELECTION_FLAGS or short_attached


def selection_override_problem(environment: Mapping[str, str]) -> str | None:
    """Why the inherited ``PYTEST_ADDOPTS`` would change which stories run, or ``None``."""
    try:
        tokens = shlex.split(environment.get("PYTEST_ADDOPTS", ""))
    except ValueError as exc:
        return f"PYTEST_ADDOPTS is not parseable ({exc}); refusing to guess its selection"
    selecting = [token for token in tokens if _selects(token)]
    if not selecting:
        return None
    return (
        "PYTEST_ADDOPTS must not select, deselect or reshape the story run "
        f"(found {' '.join(selecting)}); unset it"
    )


def child_environment(environment: Mapping[str, str]) -> dict[str, str]:
    """``environment`` without the variables through which pytest selection is inherited."""
    return {key: value for key, value in environment.items() if key not in INHERITED_PYTEST_KEYS}


def _junit_dir(argument: Path | None) -> Path:
    configured = argument or (
        Path(os.environ["STORY_JUNIT_DIR"]) if os.environ.get("STORY_JUNIT_DIR") else None
    )
    directory = configured or Path(tempfile.mkdtemp(prefix="story-gate-"))
    directory.mkdir(parents=True, exist_ok=True)
    return directory


def _pytest(arguments: Sequence[str], *, capture: bool) -> subprocess.CompletedProcess[str]:
    """Run pytest in a child that cannot inherit selection through the environment."""
    return subprocess.run(
        [sys.executable, *_PYTEST_BASE, *arguments],
        cwd=REPOSITORY_ROOT,
        check=False,
        text=True,
        capture_output=capture,
        env=child_environment(os.environ),
    )


def collect_inventory(config: ConfigName) -> list[str] | None:
    """The independent, unfiltered collection of every node ``config`` must execute."""
    selected = selected_test_ids(load_matrix(MATRIX_PATH), config)
    result = _pytest(["--collect-only", "-q", *selected], capture=True)
    if result.returncode != 0:
        print(result.stdout + result.stderr)
        return None
    return parse_collection(result.stdout)


def run_stories(config: ConfigName, raw_junit: Path) -> int:
    """Run every node the certification of ``config`` needs, writing ``raw_junit``."""
    selected = selected_test_ids(load_matrix(MATRIX_PATH), config)
    return _pytest(["-q", f"--junitxml={raw_junit}", *selected], capture=False).returncode


def _publish_redacted(raw_junit: Path, junit_dir: Path, config: str) -> None:
    """Keep only a redacted diagnostic copy; certification never reads it (redaction may
    rewrite any text, including XML structure, that equals a configured secret)."""
    published = junit_dir / f"stories-{config}.junit.txt"
    published.write_text(redact_text(raw_junit.read_text(encoding="utf-8")), encoding="utf-8")
    raw_junit.unlink()


def _summarize(report: str) -> None:
    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if not summary:
        return
    with Path(summary).open("a", encoding="utf-8") as handle:
        handle.write(f"```\n{redact_text(report)}\n```\n")


def certify_raw_report(
    config: ConfigName, raw_junit: Path, collected: Sequence[str]
) -> Certification | None:
    """The certification of ``raw_junit`` against ``collected``, or ``None`` when it is not a
    readable JUnit report."""
    try:
        executed = parse_junit(raw_junit, REPOSITORY_ROOT)
    except ElementTree.ParseError as exc:
        print(f"story gate [{config}]: FAIL the JUnit report is unreadable: {exc}")
        return None
    return certify(load_matrix(MATRIX_PATH), executed, config, REPOSITORY_ROOT, collected)


def certify_run(config: ConfigName, junit_dir: Path) -> int:
    """Run, certify from the raw report, then keep only its redacted copy."""
    raw_junit = junit_dir / f".raw-stories-{config}.xml"
    collected = collect_inventory(config)
    if collected is None:
        print(f"story gate [{config}]: FAIL the independent collection did not complete")
        return 1
    pytest_exit = run_stories(config, raw_junit)
    if not raw_junit.is_file():
        print(f"story gate [{config}]: FAIL pytest wrote no JUnit report (exit {pytest_exit})")
        return 1
    certification = certify_raw_report(config, raw_junit, collected)
    _publish_redacted(raw_junit, junit_dir, config)
    if certification is None:
        return 1
    report = render(certification, config)
    print(report)
    _summarize(report)
    return 0 if pytest_exit == 0 and certification.passed else 1


def main(argv: Sequence[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    config: ConfigName = args.config
    selection = selection_override_problem(os.environ)
    if selection is not None:
        print(f"story gate [{config}]: FAIL {selection}", file=sys.stderr)
        return SELECTION_EXIT_CODE
    problem = prerequisite_problem(config, dict(os.environ))
    if problem is not None:
        print(f"story gate [{config}]: {problem}", file=sys.stderr)
        return PREREQUISITE_EXIT_CODE
    return certify_run(config, _junit_dir(args.junit_dir))


if __name__ == "__main__":
    raise SystemExit(main())
