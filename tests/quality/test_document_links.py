"""Verification tests for the enrolled local Markdown link gate (#451)."""

from __future__ import annotations

import json
import tempfile
from pathlib import Path

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from quality.document_links import external_links, markdown_inputs, verify_document_links
from quality.support_files import authored

from quality import pipeline

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
DOCUMENT_LINKS_COMMAND = [
    "uv",
    "run",
    "--locked",
    "--group",
    "dev",
    "python",
    "-m",
    "quality.document_links_main",
]
REMOVED_UNENROLLED_DOCUMENT_CHECKERS = (
    "document_spelling.py",
    "document_spelling_main.py",
    "document_style.py",
    "document_style_main.py",
)

VALID_LOCAL_LINKS = (
    "guide.md",
    "guide.md#intro-section",
    "guide.md#L1",
    "guide.md#L1-L3",
    "code.py#L2",
    "code.py#L1-L2",
    "sub/",
)

INVALID_LOCAL_LINKS = (
    ("missing.md", "target is missing"),
    ("../outside.md", "target is missing"),
    ("empty_dir/", "target is missing"),
    ("guide.md#missing-heading", "heading is missing"),
    ("guide.md#L0", "heading is missing"),
    ("guide.md#L99", "line range is out of bounds"),
    ("guide.md#L3-L1", "line range is out of bounds"),
    ("code.py#L99", "line range is out of bounds"),
    ("code.py#not-a-line", "heading fragment requires Markdown target"),
    ("sub/#L1", "line fragment requires file target"),
    ("sub/#intro-section", "heading fragment requires Markdown target"),
)


def _seed_sample_repo(root: Path, link: str) -> None:
    (root / "index.md").write_text(f"# Index\n\nSee [target]({link}).\n", encoding="utf-8")
    (root / "guide.md").write_text("# Intro Section\n\nLine three.\n", encoding="utf-8")
    (root / "code.py").write_text("x = 1\ny = 2\n", encoding="utf-8")
    (root / "sub").mkdir()
    (root / "sub" / "nested.md").write_text("# Nested\n", encoding="utf-8")
    (root / "empty_dir").mkdir()


def _check_line_range_link(line_count: int, start: int, end: int) -> bool:
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        (root / "target.py").write_text(
            "".join(f"line_{index} = {index}\n" for index in range(1, line_count + 1)),
            encoding="utf-8",
        )
        (root / "index.md").write_text(
            f"# Index\n\n[ref](target.py#L{start}-L{end})\n", encoding="utf-8"
        )
        try:
            verify_document_links(root)
        except ValueError:
            return False
        return True


def test_repository_authored_markdown_has_zero_broken_local_links() -> None:
    # Arrange
    root = REPOSITORY_ROOT.resolve()
    files = set(authored(root, root))
    inputs = markdown_inputs(root, files)

    # Act
    external = external_links(root, files, inputs)

    # Assert
    assert external == sorted(set(external)) and len(inputs) > 0


def test_document_links_gate_is_enrolled_in_checks_registry() -> None:
    # Arrange
    expected = DOCUMENT_LINKS_COMMAND

    # Act
    enrolled = pipeline.checks(REPOSITORY_ROOT)

    # Assert
    assert expected in enrolled


@pytest.mark.parametrize("filename", REMOVED_UNENROLLED_DOCUMENT_CHECKERS)
def test_unenrolled_failing_document_checkers_are_removed(filename: str) -> None:
    # Arrange
    path = REPOSITORY_ROOT / "quality" / filename

    # Act
    exists = path.exists()

    # Assert
    assert not exists


@pytest.mark.parametrize("link", VALID_LOCAL_LINKS)
def test_verify_document_links_accepts_valid_local_targets(tmp_path: Path, link: str) -> None:
    # Arrange
    _seed_sample_repo(tmp_path, link)

    # Act
    verify_document_links(tmp_path)
    receipt: dict[str, object] = json.loads(
        (tmp_path / ".quality-results" / "document-links.json").read_text(encoding="utf-8")
    )

    # Assert
    assert receipt["external"] == []


@pytest.mark.parametrize(("link", "match"), INVALID_LOCAL_LINKS)
def test_verify_document_links_rejects_invalid_local_targets(
    tmp_path: Path, link: str, match: str
) -> None:
    # Arrange
    _seed_sample_repo(tmp_path, link)

    # Act / Assert
    with pytest.raises(ValueError, match=match):
        verify_document_links(tmp_path)


@settings(max_examples=40)
@given(
    line_count=st.integers(min_value=1, max_value=12),
    start=st.integers(min_value=1, max_value=15),
    end=st.integers(min_value=1, max_value=15),
)
def test_line_range_acceptance_matches_file_bounds(line_count: int, start: int, end: int) -> None:
    # Arrange
    expected = 1 <= start <= end <= line_count

    # Act
    accepted = _check_line_range_link(line_count, start, end)

    # Assert
    assert accepted is expected
