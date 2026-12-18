#!/usr/bin/env python3
"""Live soak monitor: rate-limits, enrichment backlog, health (CU is Alchemy UI)."""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import time
import urllib.request
from datetime import UTC, datetime
from pathlib import Path


def main() -> int:
    args = _parse()
    mark = args.mark_file.read_text(encoding="utf-8").strip()
    print(
        f"monitor start mark={mark} log={args.tracker_log} "
        f"interval_s={args.interval} (watch Alchemy Peak Throughput + CUs Used in UI)",
        flush=True,
    )
    while True:
        _tick(args, mark=mark)
        time.sleep(args.interval)


def _tick(args: argparse.Namespace, *, mark: str) -> None:
    now = datetime.now(UTC).strftime("%H:%M:%SZ")
    rl = _count_rg(args.tracker_log, "RPC_RATE_LIMIT")
    getlogs = _count_rg(args.tracker_log, r"eth_getLogs chunk .* failed")
    funding_host = _last_rg(args.tracker_log, r"funding_logs_rpc selected host=")
    health = _health(args.health_url)
    work = _work_stats(mark, env_file=args.env_file)
    print(
        f"{now} RPC_RATE_LIMIT={rl} getLogs_fail={getlogs} "
        f"events={health.get('events')} up_s={health.get('up')} "
        f"pending_insert={work.get('pending_insert')} completed={work.get('completed')} "
        f"pending_all={work.get('pending')} | {funding_host}",
        flush=True,
    )


def _parse() -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--mark-file", type=Path, default=Path("/tmp/soak18_mark.txt"))
    p.add_argument("--tracker-log", type=Path, default=Path("/tmp/soak18_tracker.log"))
    p.add_argument("--health-url", default="http://127.0.0.1:8089/health")
    p.add_argument("--interval", type=float, default=30.0)
    p.add_argument("--env-file", type=Path, default=Path(".env.featuring-audit"))
    return p.parse_args()


def _count_rg(path: Path, pattern: str) -> int:
    if not path.is_file():
        return 0
    try:
        out = subprocess.check_output(
            ["rg", "-c", pattern, str(path)],
            text=True,
            stderr=subprocess.DEVNULL,
        )
        return int(out.strip() or "0")
    except (subprocess.CalledProcessError, ValueError):
        return 0


def _last_rg(path: Path, pattern: str) -> str:
    if not path.is_file():
        return "funding_host=?"
    try:
        out = subprocess.check_output(
            ["rg", "-n", pattern, str(path)],
            text=True,
            stderr=subprocess.DEVNULL,
        )
        lines = [ln.strip() for ln in out.splitlines() if ln.strip()]
        return lines[-1].split(":", 1)[-1].strip() if lines else "funding_host=missing"
    except subprocess.CalledProcessError:
        return "funding_host=missing"


def _health(url: str) -> dict[str, object]:
    try:
        with urllib.request.urlopen(url, timeout=3) as resp:
            data = json.loads(resp.read().decode())
        return {
            "events": data.get("total_events_received"),
            "up": data.get("uptime_seconds"),
            "status": data.get("status"),
        }
    except Exception:
        return {"events": None, "up": None, "status": "down"}


def _work_stats(mark: str, *, env_file: Path) -> dict[str, int]:
    env = _load_env(env_file)
    url = env.get("DATABASE_URL")
    if not url:
        return {}
    from sqlalchemy import create_engine, text

    from polymarket_insider_tracker.storage.database import normalize_database_url

    eng = create_engine(normalize_database_url(url))
    with eng.connect() as c:
        row = (
            c.execute(
                text(
                    """
                SELECT
                  count(*) FILTER (WHERE status='pending' AND trigger='insert_time')
                    AS pending_insert,
                  count(*) FILTER (WHERE status='pending') AS pending,
                  count(*) FILTER (
                    WHERE status='completed' AND finished_at >= :m
                  ) AS completed
                FROM enrichment_work_items
                """
                ),
                {"m": mark},
            )
            .mappings()
            .one()
        )
    return {k: int(row[k] or 0) for k in row}


def _load_env(path: Path) -> dict[str, str]:
    vals: dict[str, str] = {}
    if not path.is_file():
        return vals
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        vals[key.strip()] = value.strip().strip('"').strip("'")
    return vals


if __name__ == "__main__":
    raise SystemExit(main())
