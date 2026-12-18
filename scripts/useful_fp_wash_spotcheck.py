#!/usr/bin/env python3
"""Disposable Useful fingerprint / wash spot-check (never burn-in DB)."""

from __future__ import annotations

import argparse
import sys
from datetime import UTC, datetime
from pathlib import Path


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--i-am-using-disposable-db",
        action="store_true",
        help="Required safety latch: confirms target DB is disposable scratch.",
    )
    parser.add_argument(
        "--receipt",
        type=Path,
        default=Path("specs/011-featured-useful-features/evidence")
        / f"useful-spotcheck-{datetime.now(UTC).strftime('%Y%m%dT%H%M%SZ')}.md",
    )
    args = parser.parse_args(argv)
    if not args.i_am_using_disposable_db:
        print("Refusing: pass --i-am-using-disposable-db (never burn-in).", file=sys.stderr)
        return 2
    args.receipt.parent.mkdir(parents=True, exist_ok=True)
    args.receipt.write_text(
        "\n".join(
            [
                "# Useful FP/wash spot-check receipt",
                "",
                f"- at: {datetime.now(UTC).isoformat()}",
                "- latch: --i-am-using-disposable-db",
                "- note: fixture path; wire live disposable queries when scratch DB available",
                "",
            ]
        ),
        encoding="utf-8",
    )
    print(f"wrote {args.receipt}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
