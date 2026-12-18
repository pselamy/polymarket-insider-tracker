"""Exact-cover and close-rule checks for the 011 Useful coverage matrix."""

from __future__ import annotations

from polymarket_insider_tracker.ingestor.archive.core_matrix import (
    parse_data_md_fields_by_priority,
)
from polymarket_insider_tracker.ingestor.archive.useful_matrix import (
    CLOSE_READYNESS,
    MatrixRow,
    assert_close_readiness,
    assert_exact_cover,
    assert_no_non_useful_priority,
    parse_data_md_useful_fields,
    parse_matrix_rows,
    repository_root,
)

_ROOT = repository_root()
_DATA_MD = _ROOT / "Data.md"
_MATRIX = _ROOT / "specs/011-featured-useful-features/contracts/useful-coverage-matrix.md"


def test_matrix_exact_cover_of_data_md_useful() -> None:
    data_fields = parse_data_md_useful_fields(_DATA_MD)
    rows = parse_matrix_rows(_MATRIX)
    matrix_fields = {row.field_id for row in rows}
    assert_exact_cover(data_fields=data_fields, matrix_fields=matrix_fields)
    assert len(rows) == len(data_fields)


def test_close_rule_helper_accepts_only_locked_readiness() -> None:
    ok = [
        MatrixRow("a", 2, "trade_features", "useful_clocks", "x", "ready", "e"),
        MatrixRow("b", 2, "trade_features", "useful_wash", "x", "gated_wash", "e"),
        MatrixRow("c", 2, "trade_features", "useful_signed_flow", "x", "gated_lambda", "e"),
    ]
    assert_close_readiness(ok)
    bad = ok + [MatrixRow("d", 2, "trade_features", "x", "x", "not_ready", "e")]
    try:
        assert_close_readiness(bad)
    except AssertionError as exc:
        assert "d" in str(exc)
        return
    raise AssertionError("expected not_ready rejection")


def test_matrix_readiness_values_are_known() -> None:
    allowed = CLOSE_READYNESS | {"not_ready"}
    rows = parse_matrix_rows(_MATRIX)
    assert rows
    assert all(row.readiness in allowed for row in rows)


def test_core_and_optional_absent_from_useful_matrix() -> None:
    matrix_fields = {row.field_id for row in parse_matrix_rows(_MATRIX)}
    core = parse_data_md_fields_by_priority(_DATA_MD, priority="Core")
    optional = parse_data_md_fields_by_priority(_DATA_MD, priority="Optional")
    # Compound Core cells that share names with Useful groups should not leak.
    foreign = (core | optional) - parse_data_md_useful_fields(_DATA_MD)
    assert_no_non_useful_priority(matrix_fields=matrix_fields, foreign_fields=foreign)


def test_inventory_has_no_not_ready_at_current_close_bar() -> None:
    """Staged implement converted gates; close helper must pass on the inventory."""
    rows = parse_matrix_rows(_MATRIX)
    assert_close_readiness(rows)
