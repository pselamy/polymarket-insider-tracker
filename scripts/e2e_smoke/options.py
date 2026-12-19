"""Parse authorization for the future smoke runner."""

from __future__ import annotations

import argparse
from collections.abc import Sequence

from scripts.e2e_smoke.authorization import Authorization


def parse_authorization(argv: Sequence[str]) -> Authorization:
    """Reject missing, invalid, or non-3500 authorization before startup."""
    parser = argparse.ArgumentParser(description="Bounded end-to-end smoke evidence")
    parser.add_argument("--authorization-reference", required=True)
    parser.add_argument("--request-budget", type=int, required=True)
    parser.add_argument("--minutes", type=float, default=30)
    args = parser.parse_args(argv)
    return Authorization(args.authorization_reference, args.request_budget, args.minutes)
