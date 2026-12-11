#!/usr/bin/env python3
"""Certify the story registry from executed pytest results in one configuration.

``hermetic`` runs with service configuration removed (SQLite + fakeredis behind the production
assembly); ``services`` requires ``RUN_SERVICE_TESTS=1``, ``DATABASE_URL`` and ``REDIS_URL`` and
runs the same stories on real PostgreSQL and Redis, never falling back to a fake. The JUnit report
is redacted before it is written to ``--junit-dir`` (default ``$STORY_JUNIT_DIR``, else a fresh
temporary directory). Exit status: 0 certified; 1 a story or certification rule failed; 2 a
prerequisite is missing.
"""

from __future__ import annotations

import argparse
import os
import runpy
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
        parse_junit,
        render,
    )
    from ._story_registry import selected_test_ids as selected_test_ids
    from ._verify_redaction import redact_text

REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
MATRIX_PATH = REPOSITORY_ROOT / "specs" / "story-matrix.json"
PREREQUISITE_EXIT_CODE = 2
SERVICE_KEYS = ("DATABASE_URL", "REDIS_URL")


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


def _junit_dir(argument: Path | None) -> Path:
    configured = argument or (
        Path(os.environ["STORY_JUNIT_DIR"]) if os.environ.get("STORY_JUNIT_DIR") else None
    )
    directory = configured or Path(tempfile.mkdtemp(prefix="story-gate-"))
    directory.mkdir(parents=True, exist_ok=True)
    return directory


def run_stories(config: ConfigName, raw_junit: Path) -> int:
    """Run every node the certification of ``config`` needs, writing ``raw_junit``."""
    matrix = load_matrix(MATRIX_PATH)
    command = [
        sys.executable,
        "-m",
        "pytest",
        "-p",
        "no:cacheprovider",
        "-o",
        "addopts=",
        "-q",
        f"--junitxml={raw_junit}",
        *selected_test_ids(matrix, config),
    ]
    return subprocess.run(command, cwd=REPOSITORY_ROOT, check=False).returncode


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


def certify_raw_report(config: ConfigName, raw_junit: Path) -> Certification | None:
    """The certification of ``raw_junit``, or ``None`` when it is not a readable JUnit report."""
    try:
        executed = parse_junit(raw_junit, REPOSITORY_ROOT)
    except ElementTree.ParseError as exc:
        print(f"story gate [{config}]: FAIL the JUnit report is unreadable: {exc}")
        return None
    return certify(load_matrix(MATRIX_PATH), executed, config, REPOSITORY_ROOT)


def certify_run(config: ConfigName, junit_dir: Path) -> int:
    """Run, certify from the raw report, then keep only its redacted copy."""
    raw_junit = junit_dir / f".raw-stories-{config}.xml"
    pytest_exit = run_stories(config, raw_junit)
    if not raw_junit.is_file():
        print(f"story gate [{config}]: FAIL pytest wrote no JUnit report (exit {pytest_exit})")
        return 1
    certification = certify_raw_report(config, raw_junit)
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
    problem = prerequisite_problem(config, dict(os.environ))
    if problem is not None:
        print(f"story gate [{config}]: {problem}", file=sys.stderr)
        return PREREQUISITE_EXIT_CODE
    return certify_run(config, _junit_dir(args.junit_dir))


if __name__ == "__main__":
    raise SystemExit(main())
