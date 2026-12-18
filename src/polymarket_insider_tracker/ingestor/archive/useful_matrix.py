"""Parse Data.md §§1–6 Useful rows and the 011 coverage matrix (FR-001)."""

from __future__ import annotations

from pathlib import Path

from polymarket_insider_tracker.ingestor.archive.core_matrix import (
    MatrixRow,
    assert_exact_cover,
    parse_data_md_fields_by_priority,
    parse_matrix_rows,
    repository_root,
)

__all__ = [
    "CLOSE_READYNESS",
    "MatrixRow",
    "assert_exact_cover",
    "assert_close_readiness",
    "assert_no_non_useful_priority",
    "parse_data_md_useful_fields",
    "parse_matrix_rows",
    "repository_root",
]

CLOSE_READYNESS = frozenset(
    {
        "ready",
        "gated_wash",
        "gated_lambda",
        "gated_funding_cluster",
        "gated_hydrate",
        "gated_identity",
        "dual_listed_core",
    }
)


def parse_data_md_useful_fields(data_md: Path) -> set[str]:
    """Return §§1–6 Priority=Useful field_id set from Data.md tables."""
    return parse_data_md_fields_by_priority(data_md, priority="Useful")


def assert_close_readiness(rows: list[MatrixRow]) -> None:
    bad = [row.field_id for row in rows if row.readiness not in CLOSE_READYNESS]
    if bad:
        raise AssertionError(f"close readiness forbids not_ready; bad={bad!r}")


def assert_no_non_useful_priority(*, matrix_fields: set[str], foreign_fields: set[str]) -> None:
    leaked = sorted(matrix_fields & foreign_fields)
    if leaked:
        raise AssertionError(f"Core/Optional fields must not appear in Useful matrix: {leaked!r}")
