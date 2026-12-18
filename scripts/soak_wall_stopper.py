#!/usr/bin/env python3
"""Mark-relative soak wall stopper that survives parent-shell death.

Writes a durable mark+target, waits until wall end (or --until), then SIGTERMs
the tracker PID. Prefer this over ``sleep N && kill`` in an interactive shell.

Example::

    MARK=$(date -u +%Y-%m-%dT%H:%M:%SZ)
    echo "$MARK" > /tmp/soak13_mark.txt
    # start tracker; capture PID
    python scripts/soak_wall_stopper.py \\
      --mark-file /tmp/soak13_mark.txt \\
      --wall-seconds 7200 \\
      --pid-file /tmp/soak13_tracker.pid \\
      --log-file /tmp/soak13_stopper.log &
    disown
"""

from __future__ import annotations

import argparse
import os
import signal
import sys
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path


def _parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--mark-file", type=Path, required=True)
    p.add_argument("--wall-seconds", type=int)
    p.add_argument("--until", help="Absolute UTC ISO end (overrides --wall-seconds).")
    p.add_argument("--pid", type=int)
    p.add_argument("--pid-file", type=Path)
    p.add_argument("--log-file", type=Path, required=True)
    p.add_argument("--poll-seconds", type=float, default=5.0)
    p.add_argument("--signal", default="SIGTERM", choices=("SIGTERM", "SIGINT"))
    return p.parse_args()


def main() -> int:
    args = _parse_args()
    mark = _read_mark(args.mark_file)
    end = _resolve_end(mark, args)
    pid = _resolve_pid(args)
    _log(args.log_file, f"armed mark={mark.isoformat()} end={end.isoformat()} pid={pid}")
    _wait_until(end, args.poll_seconds, args.log_file)
    return _signal_pid(pid, args.signal, args.log_file)


def _read_mark(path: Path) -> datetime:
    raw = path.read_text(encoding="utf-8").strip().splitlines()[0].strip()
    if raw.startswith("RUN_MARK="):
        raw = raw.split("=", 1)[1].strip()
    return _parse_utc(raw)


def _resolve_end(mark: datetime, args: argparse.Namespace) -> datetime:
    if args.until:
        return _parse_utc(args.until)
    if args.wall_seconds is None:
        raise SystemExit("pass --wall-seconds or --until")
    return mark + timedelta(seconds=args.wall_seconds)


def _resolve_pid(args: argparse.Namespace) -> int:
    if args.pid is not None:
        return args.pid
    if args.pid_file is None:
        raise SystemExit("pass --pid or --pid-file")
    return int(args.pid_file.read_text(encoding="utf-8").strip())


def _parse_utc(raw: str) -> datetime:
    text = raw.replace("Z", "+00:00")
    value = datetime.fromisoformat(text)
    if value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


def _wait_until(end: datetime, poll: float, log_file: Path) -> None:
    while True:
        now = datetime.now(UTC)
        remaining = (end - now).total_seconds()
        if remaining <= 0:
            return
        _log(log_file, f"waiting remaining_s={remaining:.1f}")
        time.sleep(min(poll, remaining))


def _signal_pid(pid: int, sig_name: str, log_file: Path) -> int:
    sig = getattr(signal, sig_name)
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        _log(log_file, f"pid {pid} already gone")
        return 0
    os.kill(pid, sig)
    _log(log_file, f"sent {sig_name} to pid={pid}")
    return 0


def _log(path: Path, message: str) -> None:
    stamp = datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    line = f"{stamp} {message}\n"
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as handle:
        handle.write(line)
        handle.flush()


if __name__ == "__main__":
    sys.exit(main())
