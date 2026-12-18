#!/usr/bin/env python3
"""Detach featuring-audit tracker + mark-relative wall stopper (survives shell exit)."""

from __future__ import annotations

import argparse
import os
import subprocess
import sys
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path


def _parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--env-file", type=Path, default=Path(".env.featuring-audit"))
    p.add_argument("--health-port", type=int, default=8089)
    p.add_argument("--wall-seconds", type=int, default=7200)
    p.add_argument("--mark-file", type=Path, default=Path("/tmp/soak14_mark.txt"))
    p.add_argument("--tracker-pid-file", type=Path, default=Path("/tmp/soak14_tracker.pid"))
    p.add_argument("--stopper-pid-file", type=Path, default=Path("/tmp/soak14_stopper.pid"))
    p.add_argument("--tracker-log", type=Path, default=Path("/tmp/soak14_tracker.log"))
    p.add_argument("--stopper-log", type=Path, default=Path("/tmp/soak14_stopper.log"))
    p.add_argument("--repo-root", type=Path, default=Path.cwd())
    return p.parse_args()


def main() -> int:
    args = _parse_args()
    root = args.repo_root.resolve()
    env = _load_env(root / args.env_file if not args.env_file.is_absolute() else args.env_file)
    mark = datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    args.mark_file.write_text(f"{mark}\n", encoding="utf-8")
    python = str(root / ".venv" / "bin" / "python")
    tracker = _spawn(
        [python, "-u", "-m", "polymarket_insider_tracker", "--dry-run", f"--health-port={args.health_port}"],
        cwd=root,
        env=env,
        log_path=args.tracker_log,
    )
    args.tracker_pid_file.write_text(f"{tracker.pid}\n", encoding="utf-8")
    time.sleep(5)
    stopper = _spawn(
        [
            python,
            "-u",
            str(root / "scripts" / "soak_wall_stopper.py"),
            "--mark-file",
            str(args.mark_file),
            "--wall-seconds",
            str(args.wall_seconds),
            "--pid-file",
            str(args.tracker_pid_file),
            "--log-file",
            str(args.stopper_log),
        ],
        cwd=root,
        env=env,
        log_path=args.stopper_log.with_name(f"{args.stopper_log.stem}_stdout.log"),
    )
    args.stopper_pid_file.write_text(f"{stopper.pid}\n", encoding="utf-8")
    print(
        {
            "mark": mark,
            "end": _end_iso(mark, args.wall_seconds),
            "tracker_pid": tracker.pid,
            "stopper_pid": stopper.pid,
            "health_port": args.health_port,
        }
    )
    return 0


def _end_iso(mark: str, wall_seconds: int) -> str:
    start = datetime.fromisoformat(mark.replace("Z", "+00:00")).astimezone(UTC)
    return (start + timedelta(seconds=wall_seconds)).strftime("%Y-%m-%dT%H:%M:%SZ")


def _spawn(
    cmd: list[str],
    *,
    cwd: Path,
    env: dict[str, str],
    log_path: Path,
) -> subprocess.Popen[bytes]:
    log_path.parent.mkdir(parents=True, exist_ok=True)
    handle = log_path.open("w", encoding="utf-8")
    return subprocess.Popen(
        cmd,
        cwd=str(cwd),
        env=env,
        stdin=subprocess.DEVNULL,
        stdout=handle,
        stderr=subprocess.STDOUT,
        start_new_session=True,
        close_fds=True,
    )


def _load_env(path: Path) -> dict[str, str]:
    env = os.environ.copy()
    for key in (
        "ARCHIVE_FEATURE_VERSION",
        "ARCHIVE_FEATURING_CONFIG_VERSION",
        "ARCHIVE_ENRICHMENT_HYDRATE_PAGES",
        "ARCHIVE_ENRICHMENT_HYDRATE_SECONDS",
        "ARCHIVE_ENRICHMENT_HYDRATE_PAGES_HEAVY",
        "ARCHIVE_ENRICHMENT_HYDRATE_SECONDS_HEAVY",
        "ARCHIVE_ENRICHMENT_WALL_SECONDS",
        "ARCHIVE_ENRICHMENT_RPC_CAP",
        "ARCHIVE_ENRICHMENT_CONCURRENCY",
        "ARCHIVE_FUNDING_MAX_LOOKBACK_BLOCKS",
        "DATABASE_URL",
        "HEALTH_PORT",
        "POLYGON_RPC_URL",
        "POLYGON_FALLBACK_RPC_URL",
        "DRY_RUN",
    ):
        env.pop(key, None)
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        env[key.strip()] = value.strip().strip('"').strip("'")
    return env


if __name__ == "__main__":
    sys.exit(main())
