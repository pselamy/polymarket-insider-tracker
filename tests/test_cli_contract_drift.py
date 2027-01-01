"""Automated CLI, README, metadata, and contract drift parity tests (#288, NFR-015)."""

from __future__ import annotations

import ast
import contextlib
import html
import importlib.metadata
import io
import os
import re
import subprocess
import sys
import tomllib
import xml.etree.ElementTree as ET
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import TypeGuard
from urllib.parse import urlsplit

import pytest
from hypothesis import given
from hypothesis import strategies as st
from markdown_it import MarkdownIt
from markdown_it.token import Token
from pydantic_settings import BaseSettings

import polymarket_insider_tracker
import polymarket_insider_tracker.__main__ as cli_main_module
from polymarket_insider_tracker.__main__ import (
    EXIT_BROKEN_PIPE,
    EXIT_CONFIG_ERROR,
    EXIT_ERROR,
    EXIT_INTERRUPTED,
    EXIT_SUCCESS,
    print_banner,
)
from polymarket_insider_tracker.alerter.channels.telegram import TELEGRAM_API_BASE
from polymarket_insider_tracker.alerter.formatter import (
    POLYGONSCAN_ADDRESS_URL,
    POLYMARKET_MARKET_URL,
    RESEARCH_DISCLAIMER,
)
from polymarket_insider_tracker.cli_flags import registered_flag_names, render_help_text
from polymarket_insider_tracker.config import PolymarketSettings, Settings
from polymarket_insider_tracker.ingestor._attempt_budget import (
    DEFAULT_MAX_ATTEMPTS,
    DEFAULT_WINDOW_SECONDS,
)
from polymarket_insider_tracker.ingestor.v2_cursor_walk import MAX_WALK_PAGES, MAX_WALK_ROWS
from polymarket_insider_tracker.ingestor.v2_page import V2_PAGE_LIMIT
from polymarket_insider_tracker.profiler import funding as funding_module
from tests.hidden_markdown import HIDDEN_ON_GITHUB, hide

REPO_ROOT = Path(__file__).resolve().parents[1]
README_PATH = REPO_ROOT / "README.md"
CONFIGURATION_PATH = REPO_ROOT / "docs/configuration.md"
INGESTION_PATH = REPO_ROOT / "docs/trade-ingestion.md"
TROUBLESHOOTING_PATH = REPO_ROOT / "docs/troubleshooting.md"
ALERT_DATA_PATH = REPO_ROOT / "docs/alert-data.md"
MOVED_DOCS = (
    ALERT_DATA_PATH,
    CONFIGURATION_PATH,
    REPO_ROOT / "docs/migration-notes.md",
    REPO_ROOT / "docs/service-checks.md",
    INGESTION_PATH,
    TROUBLESHOOTING_PATH,
    REPO_ROOT / "docs/walkthrough.md",
)
ADDITIONAL_MOVED_DOCS = (
    REPO_ROOT / "docs/scoring.md",
    REPO_ROOT / "docs/supported-runtime.md",
    REPO_ROOT / "docs/verification-profiles.md",
)
README_IMAGES_DIR = REPO_ROOT / "docs/images"
ENV_EXAMPLE_PATH = REPO_ROOT / ".env.example"
AGENTS_PATH = REPO_ROOT / "AGENTS.md"
CHANGELOG_PATH = REPO_ROOT / "CHANGELOG.md"
SPEC_005_PATH = REPO_ROOT / "specs" / "005-readme-promised-cli" / "spec.md"
PYPROJECT_PATH = REPO_ROOT / "pyproject.toml"
CLI_CONTRACT_PATH = REPO_ROOT / "specs" / "005-readme-promised-cli" / "contracts" / "cli.md"
MAIN_MODULE_PATH = REPO_ROOT / "src" / "polymarket_insider_tracker" / "__main__.py"
SCRIPT_NAME = "polymarket-insider-tracker"

STALE_V1_PUBLIC_DOC_STRINGS: tuple[str, ...] = (
    "10,000-row page",
    "offset=10000",
    "five to seven minutes",
    "takeronly=false",
    "200 requests per 10 seconds",
    "two full pages",
)
STALE_V1_CONTRIBUTOR_STRINGS: tuple[str, ...] = (
    "about 1% of the published limit",
    "200 requests per 10 seconds",
    "takeronly=false",
    "single documented recovery page",
    "exactly once",
)
STALE_MATIC_TRACING_STRINGS: tuple[str, ...] = (
    "usdc/matic",
    "matic transfer tracing",
)

APPROVED_HEADLINE = (
    "Monitor public Polymarket trades for size anomalies, niche-market context,"
    " and wallet observations."
)
README_GOAL = "**Goal: detect informed money before the market moves.**"
README_STATUS = (
    "A free, open-source monitor that scores unusually large bets on Polymarket and can alert you"
    " on Discord or Telegram. For researchers, journalists and traders who want to see the evidence."
    " Today: a research preview; by default [no alert can fire yet](#what-it-detects)."
)
README_OPENING = f"# Polymarket Insider Tracker\n\n{README_GOAL}\n\n{README_STATUS}\n\n"
PROHIBITED_CLAIMS: tuple[str, ...] = (
    "before the market moves",
    "informed money",
    "detect insider",
)
PRECEDENCE_FORMULA = "CLI flag > environment variable (process environment > .env) > default"
EXPECTED_REGISTERED_FLAGS: frozenset[str] = frozenset(
    {
        "-h",
        "--help",
        "--version",
        "--config-check",
        "--log-level",
        "--dry-run",
        "--nodry-run",
        "--health-port",
    }
)
EXPECTED_EXIT_CODES: tuple[str, ...] = ("0", "1", "2", "130", "141", "143", "128+N")
CLI_CONFIGURABLE_ENV_VARS: tuple[str, ...] = ("LOG_LEVEL", "DRY_RUN", "HEALTH_PORT")

_CODE_SPAN_RE = re.compile(r"`([^`]+)`")
_PORT_RANGE_RE = re.compile(r"Integer in `(\d+)`[–-]`(\d+)`")
_HELP_ENV_DEFAULT_RE = re.compile(r"^\s+Env:\s+(\S+)\s+\|\s+Default:\s+(\S+)\s*$")
_HELP_EXIT_CODE_RE = re.compile(r"^\s{2}(\d+(?:\+N)?)\s{2,}")


def _is_object_dict(value: object) -> TypeGuard[dict[object, object]]:
    return isinstance(value, dict)


def _is_str_dict(value: object) -> TypeGuard[dict[str, object]]:
    return _is_object_dict(value) and all(isinstance(key, str) for key in value)


def _read_text(path: Path) -> str:
    return path.read_text(encoding="utf-8")


def _extract_contract_block(marker: str) -> bytes:
    pattern = re.compile(
        rf"<!-- {re.escape(marker)}:start -->\n```text\n(.*?)\n```\n<!-- {re.escape(marker)}:end -->",
        re.DOTALL,
    )
    match = pattern.search(_read_text(CLI_CONTRACT_PATH))
    if match is None:
        raise ValueError(f"Missing contract block marker {marker!r}")
    return f"{match.group(1)}\n".encode()


def _console_script_path() -> Path:
    return Path(sys.executable).parent / SCRIPT_NAME


def _isolated_env() -> dict[str, str]:
    env: dict[str, str] = {"COLUMNS": "80", "PYTHONUTF8": "1"}
    if "PATH" in os.environ:
        env["PATH"] = os.environ["PATH"]
    return env


def _run_subprocess_bytes(command: Sequence[str], cwd: Path) -> tuple[int, bytes, bytes]:
    completed = subprocess.run(
        command,
        cwd=cwd,
        env=_isolated_env(),
        capture_output=True,
        check=False,
        timeout=30,
    )
    return completed.returncode, completed.stdout, completed.stderr


def _invoke_main_bytes(argv: Sequence[str]) -> tuple[int | str | None, bytes, bytes]:
    stdout_buf = io.StringIO()
    stderr_buf = io.StringIO()
    exit_code: int | str | None = None
    with contextlib.redirect_stdout(stdout_buf), contextlib.redirect_stderr(stderr_buf):
        try:
            cli_main_module.main(argv)
        except SystemExit as exc:
            exit_code = exc.code
    return exit_code, stdout_buf.getvalue().encode("utf-8"), stderr_buf.getvalue().encode("utf-8")


def _capture_banner_bytes() -> bytes:
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        print_banner()
    return buf.getvalue().encode("utf-8")


def _load_pyproject_project_table() -> dict[str, object]:
    loaded: object = tomllib.loads(_read_text(PYPROJECT_PATH))
    if not _is_str_dict(loaded):
        raise TypeError("pyproject.toml did not parse as a TOML table")
    project = loaded.get("project")
    if not _is_str_dict(project):
        raise TypeError("pyproject.toml [project] table missing")
    return project


def _find_matching_close(tokens: list[Token], start: int, close_type: str) -> int:
    for idx in range(start + 1, len(tokens)):
        if tokens[idx].type == close_type:
            return idx
    raise ValueError(f"Unclosed markdown token {close_type!r} from index {start}")


def _extract_row_cells(tokens: list[Token], start: int, end: int) -> list[str]:
    return [
        tokens[idx + 1].content.strip()
        for idx in range(start, end)
        if tokens[idx].type in {"th_open", "td_open"}
    ]


def _extract_table_rows(tokens: list[Token], table_start: int, table_end: int) -> list[list[str]]:
    rows: list[list[str]] = []
    idx = table_start
    while idx < table_end:
        if tokens[idx].type == "tr_open":
            row_end = _find_matching_close(tokens, idx, "tr_close")
            rows.append(_extract_row_cells(tokens, idx, row_end))
            idx = row_end + 1
            continue
        idx += 1
    return rows


def _table_rows_to_dicts(rows: list[list[str]]) -> list[dict[str, str]]:
    if not rows:
        return []
    headers = rows[0]
    return [dict(zip(headers, row, strict=True)) for row in rows[1:]]


def _parse_markdown(markdown_text: str) -> list[Token]:
    return MarkdownIt("commonmark").enable("table").parse(markdown_text)


def _tables_by_heading(markdown_text: str) -> dict[str, list[dict[str, str]]]:
    tokens = _parse_markdown(markdown_text)
    tables: dict[str, list[dict[str, str]]] = {}
    current_heading = ""
    idx = 0
    while idx < len(tokens):
        token = tokens[idx]
        if token.type == "heading_open":
            current_heading = tokens[idx + 1].content.strip()
        elif token.type == "table_open" and current_heading not in tables:
            end_idx = _find_matching_close(tokens, idx, "table_close")
            tables[current_heading] = _table_rows_to_dicts(
                _extract_table_rows(tokens, idx, end_idx)
            )
            idx = end_idx
        idx += 1
    return tables


def _opens_in_plain_sight(readme_text: str) -> bool:
    """Whether the page begins with the opening itself, so that nothing can hide it."""
    return readme_text.startswith(README_OPENING)


def _link_targets(paragraph: Token) -> list[str]:
    return [
        str(child.attrs["href"]) for child in paragraph.children or [] if child.type == "link_open"
    ]


def _heading_level(token: Token) -> int:
    return int(token.tag[1:])


def _headings_with_lines(tokens: list[Token]) -> list[tuple[str, int, int]]:
    return [
        (_strip_markdown_code(tokens[idx + 1].content), _heading_level(token), token.map[0])
        for idx, token in enumerate(tokens)
        if token.type == "heading_open" and token.map is not None
    ]


def _next_section_end(
    headings: list[tuple[str, int, int]],
    start_idx: int,
    start_level: int,
    total_lines: int,
) -> int:
    for _, level, line in headings[start_idx + 1 :]:
        if level <= start_level:
            return line
    return total_lines


def _section_line_range(tokens: list[Token], heading: str, total_lines: int) -> tuple[int, int]:
    headings = _headings_with_lines(tokens)
    for idx, (text, level, line) in enumerate(headings):
        if text == heading:
            return line, _next_section_end(headings, idx, level, total_lines)
    raise ValueError(f"Heading {heading!r} not found")


def _section_text(markdown_text: str, heading: str) -> str:
    tokens = _parse_markdown(markdown_text)
    lines = markdown_text.splitlines()
    start_line, end_line = _section_line_range(tokens, heading, len(lines))
    return "\n".join(lines[start_line:end_line])


def _strip_markdown_code(text: str) -> str:
    return text.replace("`", "").strip()


def _normalize_wrapped_text(text: str) -> str:
    return " ".join(text.split())


def _normalize_markdown_text(text: str) -> str:
    tokens = MarkdownIt("commonmark").parseInline(text, {})
    parts = [child.content for token in tokens for child in (token.children or []) if child.content]
    return _normalize_wrapped_text("".join(parts))


def _normalize_option_spelling(cell: str) -> str:
    return _normalize_wrapped_text(_strip_markdown_code(cell))


def _contract_port_placeholder(allowed: str) -> str:
    match = _PORT_RANGE_RE.search(allowed)
    if match is None:
        raise ValueError(f"Missing integer range in contract Allowed Values: {allowed!r}")
    return f"<{match.group(1)}-{match.group(2)}>"


def _contract_row_option_spelling(row: dict[str, str]) -> str:
    aliases = _normalize_option_spelling(row["Flag & Aliases"]).replace(" / ", ", ")
    flag_type = row["Type"].lower()
    if flag_type.startswith("string enum"):
        enum_values = _CODE_SPAN_RE.findall(row["Allowed Values"])
        return f"{aliases} <{'|'.join(enum_values)}>"
    if "integer" in flag_type:
        return f"{aliases} {_contract_port_placeholder(row['Allowed Values'])}"
    return aliases


def _normalize_default_cell(cell: str) -> str:
    cleaned = _strip_markdown_code(cell)
    return cleaned.split(" ", 1)[0]


def _normalize_env_cell(cell: str) -> str:
    cleaned = _strip_markdown_code(cell)
    return "none" if cleaned.lower() in {"none", "—", "-"} else cleaned


def _normalize_exit_code_cell(cell: str) -> str:
    cleaned = _strip_markdown_code(cell)
    head = cleaned.split(" (", 1)[0]
    return head.replace(" ", "")


def _parse_help_description(help_text: str) -> str:
    lines = help_text.splitlines()
    options_idx = lines.index("Options:")
    desc_lines = [line.strip() for line in lines[2:options_idx] if line.strip()]
    return " ".join(desc_lines)


def _help_section_lines(help_text: str, start_header: str, end_header: str) -> list[str]:
    lines = help_text.splitlines()
    start = lines.index(start_header) + 1
    end = lines.index(end_header)
    return lines[start:end]


def _parse_help_option_specs(help_text: str) -> list[tuple[str, str, str]]:
    specs: list[tuple[str, str, str]] = []
    current_option = ""
    for line in _help_section_lines(help_text, "Options:", "Precedence:"):
        if line.startswith("  -"):
            current_option = _normalize_option_spelling(line)
            continue
        match = _HELP_ENV_DEFAULT_RE.match(line)
        if match is not None:
            specs.append((current_option, _normalize_env_cell(match.group(1)), match.group(2)))
    return specs


def _append_help_exit_line(entries: list[tuple[str, list[str]]], line: str) -> None:
    match = _HELP_EXIT_CODE_RE.match(line)
    if match is not None:
        entries.append((match.group(1), [line[match.end() :].strip()]))
        return
    stripped = line.strip()
    if stripped and entries:
        entries[-1][1].append(stripped)


def _parse_help_exit_entries(help_text: str) -> tuple[tuple[str, str], ...]:
    entries: list[tuple[str, list[str]]] = []
    for line in _help_section_lines(help_text, "Exit Codes:", "Examples:"):
        _append_help_exit_line(entries, line)
    return tuple((code, _normalize_wrapped_text(" ".join(parts))) for code, parts in entries)


def _documented_cli_option_specs() -> list[tuple[str, str, str]]:
    rows = _tables_by_heading(_read_text(CONFIGURATION_PATH))["CLI Options"]
    return [
        (
            _normalize_option_spelling(row["Option"]),
            _normalize_env_cell(row["Environment Variable"]),
            _normalize_default_cell(row["Default"]),
        )
        for row in rows
    ]


def _contract_cli_option_specs() -> list[tuple[str, str, str]]:
    rows = _tables_by_heading(_read_text(CLI_CONTRACT_PATH))["2.2 Flag Reference Table"]
    return [
        (
            _contract_row_option_spelling(row),
            _normalize_env_cell(row["Env Fallback"]),
            _normalize_default_cell(row["Default"]),
        )
        for row in rows
    ]


def _contract_help_option_specs() -> list[tuple[str, str, str]]:
    return _parse_help_option_specs(_extract_contract_block("cli-help").decode("utf-8"))


def _documented_exit_entries() -> tuple[tuple[str, str], ...]:
    rows = _tables_by_heading(_read_text(CONFIGURATION_PATH))["Exit Codes"]
    return tuple(
        (_normalize_exit_code_cell(row["Code"]), _normalize_markdown_text(row["Meaning"]))
        for row in rows
    )


def _contract_help_exit_entries() -> tuple[tuple[str, str], ...]:
    return _parse_help_exit_entries(_extract_contract_block("cli-help").decode("utf-8"))


def _contract_exit_codes() -> tuple[str, ...]:
    rows = _tables_by_heading(_read_text(CLI_CONTRACT_PATH))[
        "4. Exit Codes & Signal Termination Outcomes"
    ]
    return tuple(_normalize_exit_code_cell(row["Code"]) for row in rows)


def _format_setting_default(value: object) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    return str(value)


def _settings_cli_defaults() -> dict[str, str]:
    defaults: dict[str, str] = {}
    for field in Settings.model_fields.values():
        if field.alias in CLI_CONFIGURABLE_ENV_VARS:
            defaults[field.alias] = _format_setting_default(field.default)
    return defaults


def _env_defaults_from_specs(specs: Sequence[tuple[str, str, str]]) -> dict[str, str]:
    return {env: default for _, env, default in specs if env != "none"}


def _documented_env_table_defaults() -> dict[str, str]:
    rows = _tables_by_heading(_read_text(CONFIGURATION_PATH))["Environment Variables"]
    return {
        _strip_markdown_code(row["Variable"]): _normalize_default_cell(row["Default"])
        for row in rows
        if _strip_markdown_code(row["Variable"]) in CLI_CONFIGURABLE_ENV_VARS
    }


def _node_import_roots(node: ast.AST) -> set[str]:
    if isinstance(node, ast.Import):
        return {alias.name.split(".", 1)[0] for alias in node.names}
    if isinstance(node, ast.ImportFrom) and node.module is not None:
        return {node.module.split(".", 1)[0]}
    return set()


def _imported_module_names(source_path: Path) -> set[str]:
    tree = ast.parse(_read_text(source_path))
    names: set[str] = set()
    for node in ast.walk(tree):
        names.update(_node_import_roots(node))
    return names


_INLINE_BREAK_TYPES: frozenset[str] = frozenset({"softbreak", "hardbreak"})
_HTML_BREAK_TAG_RE = re.compile(r"<br\s*/?>", re.IGNORECASE)
_HTML_TAG_RE = re.compile(
    r"<!--(?:>|->|.*?-->)|<(?:[^<>\"']|\"[^\"]*\"|'[^']*')+>",
    re.DOTALL,
)
_HTML_TEXT_ATTR_RE = re.compile(
    r"""(?<=\s)(?:alt|title|aria-label)\s*=\s*(?:"([^"]*)"|'([^']*)')""",
    re.IGNORECASE,
)


def _html_inline_visible_text(content: str) -> str:
    return " " if _HTML_BREAK_TAG_RE.fullmatch(content) else ""


def _inline_leaf_visible_text(token: Token) -> str:
    if token.type in _INLINE_BREAK_TYPES:
        return " "
    if token.type == "html_inline":
        return _html_inline_visible_text(token.content)
    return token.content


def _inline_token_visible_text(token: Token) -> str:
    if not token.children:
        return _inline_leaf_visible_text(token)
    return "".join(map(_inline_token_visible_text, token.children))


def _block_token_visible_text(token: Token) -> str:
    if token.type == "inline":
        return _inline_token_visible_text(token)
    if token.type in {"fence", "code_block"}:
        return token.content
    if token.type == "html_block":
        return _HTML_TAG_RE.sub(" ", token.content)
    return ""


def _matched_attr_value(match: re.Match[str]) -> str:
    raw = match.group(1) or match.group(2) or ""
    return _normalize_wrapped_text(html.unescape(raw))


def _single_tag_attribute_texts(tag: str) -> list[str]:
    if tag.startswith("<!--"):
        return []
    values = (_matched_attr_value(match) for match in _HTML_TEXT_ATTR_RE.finditer(tag))
    return [value for value in values if value]


def _html_tag_attribute_texts(html_text: str) -> list[str]:
    return [
        value
        for match in _HTML_TAG_RE.finditer(html_text)
        for value in _single_tag_attribute_texts(match.group(0))
    ]


def _token_title_text(token: Token) -> list[str]:
    title = token.attrs.get("title")
    if isinstance(title, str) and title:
        return [_normalize_wrapped_text(title)]
    return []


def _token_attribute_texts(token: Token) -> list[str]:
    parts = _token_title_text(token)
    if token.type in {"html_inline", "html_block"}:
        parts.extend(_html_tag_attribute_texts(token.content))
    for child in token.children or ():
        parts.extend(_token_attribute_texts(child))
    return parts


def _markdown_surface_segments(text: str) -> list[str]:
    tokens = MarkdownIt("commonmark").enable("table").enable("strikethrough").parse(text)
    visible = _normalize_wrapped_text(" ".join(_block_token_visible_text(t) for t in tokens))
    attributes = [value for token in tokens for value in _token_attribute_texts(token)]
    return [visible, *attributes]


def _svg_node_visible_text(element: ET.Element) -> str:
    if element.tag.rsplit("}", 1)[-1] == "style":
        return element.tail or ""
    pieces = [element.text or "", *map(_svg_node_visible_text, element), element.tail or ""]
    return " ".join(pieces)


def _svg_aria_labels(root: ET.Element) -> list[str]:
    return [
        _normalize_wrapped_text(label)
        for element in root.iter()
        if (label := element.attrib.get("aria-label"))
    ]


def _svg_surface_segments(svg_text: str) -> list[str]:
    root = ET.fromstring(svg_text)
    visible = _normalize_wrapped_text(_svg_node_visible_text(root))
    return [visible, *_svg_aria_labels(root)]


def _surface_text_segments(surface: str, text: str) -> list[str]:
    if surface.endswith(".svg"):
        return _svg_surface_segments(text)
    return _markdown_surface_segments(text)


def _claim_in_segments(segments: Sequence[str], claim: str) -> bool:
    return any(claim in segment for segment in segments)


def _claims_in_surface(surface: str, text: str) -> list[tuple[str, str]]:
    segments = [segment.lower() for segment in _surface_text_segments(surface, text)]
    return [(surface, claim) for claim in PROHIBITED_CLAIMS if _claim_in_segments(segments, claim)]


def _prohibited_claim_hits(surfaces: dict[str, str]) -> list[tuple[str, str]]:
    return [hit for surface, text in surfaces.items() for hit in _claims_in_surface(surface, text)]


def _readme_without_goal_line(readme_text: str) -> str:
    lines = readme_text.splitlines()
    if len(lines) > 2 and lines[2] == README_GOAL:
        lines[2] = ""
    return "\n".join(lines)


def _public_claim_surfaces() -> dict[str, str]:
    project = _load_pyproject_project_table()
    docs = (*MOVED_DOCS, *ADDITIONAL_MOVED_DOCS, *sorted(README_IMAGES_DIR.glob("*.svg")))
    return {
        "README.md": _readme_without_goal_line(_read_text(README_PATH)),
        "pyproject.toml": str(project.get("description", "")),
        "__init__.py": str(polymarket_insider_tracker.__doc__ or ""),
        "--help": render_help_text(),
        **{path.relative_to(REPO_ROOT).as_posix(): _read_text(path) for path in docs},
    }


def test_contract_help_block_has_exact_expected_geometry() -> None:
    # Arrange
    raw = _extract_contract_block("cli-help")

    # Act
    geometry = (
        len(raw),
        raw.count(b"\n"),
        b"\r" in raw,
        max(len(line) for line in raw.decode("utf-8").splitlines()) <= 80,
    )

    # Assert
    assert geometry == (2404, 60, False, True)


def test_render_help_text_matches_contract_exact_bytes() -> None:
    # Arrange
    expected = _extract_contract_block("cli-help")

    # Act
    actual = render_help_text().encode("utf-8")

    # Assert
    assert actual == expected


def test_main_long_help_matches_contract_exact_bytes() -> None:
    # Arrange
    expected = (EXIT_SUCCESS, _extract_contract_block("cli-help"), b"")

    # Act
    actual = _invoke_main_bytes(["--help"])

    # Assert
    assert actual == expected


def test_main_short_help_matches_contract_exact_bytes() -> None:
    # Arrange
    expected = (EXIT_SUCCESS, _extract_contract_block("cli-help"), b"")

    # Act
    actual = _invoke_main_bytes(["-h"])

    # Assert
    assert actual == expected


def test_console_script_long_help_matches_contract_exact_bytes(tmp_path: Path) -> None:
    # Arrange
    expected = (EXIT_SUCCESS, _extract_contract_block("cli-help"), b"")

    # Act
    actual = _run_subprocess_bytes([str(_console_script_path()), "--help"], tmp_path)

    # Assert
    assert actual == expected


def test_console_script_short_help_matches_contract_exact_bytes(tmp_path: Path) -> None:
    # Arrange
    expected = (EXIT_SUCCESS, _extract_contract_block("cli-help"), b"")

    # Act
    actual = _run_subprocess_bytes([str(_console_script_path()), "-h"], tmp_path)

    # Assert
    assert actual == expected


def test_module_cli_long_help_matches_contract_exact_bytes(tmp_path: Path) -> None:
    # Arrange
    expected = (EXIT_SUCCESS, _extract_contract_block("cli-help"), b"")

    # Act
    actual = _run_subprocess_bytes(
        [sys.executable, "-m", "polymarket_insider_tracker", "--help"],
        tmp_path,
    )

    # Assert
    assert actual == expected


def test_module_cli_short_help_matches_contract_exact_bytes(tmp_path: Path) -> None:
    # Arrange
    expected = (EXIT_SUCCESS, _extract_contract_block("cli-help"), b"")

    # Act
    actual = _run_subprocess_bytes(
        [sys.executable, "-m", "polymarket_insider_tracker", "-h"],
        tmp_path,
    )

    # Assert
    assert actual == expected


def test_contract_version_block_has_exact_expected_geometry() -> None:
    # Arrange
    raw = _extract_contract_block("cli-version")

    # Act
    geometry = (len(raw), raw.count(b"\n"), b"\r" in raw)

    # Assert
    assert geometry == (33, 1, False)


def test_main_version_matches_contract_exact_bytes() -> None:
    # Arrange
    expected = (EXIT_SUCCESS, _extract_contract_block("cli-version"), b"")

    # Act
    actual = _invoke_main_bytes(["--version"])

    # Assert
    assert actual == expected


def test_console_script_version_matches_contract_exact_bytes(tmp_path: Path) -> None:
    # Arrange
    expected = (EXIT_SUCCESS, _extract_contract_block("cli-version"), b"")

    # Act
    actual = _run_subprocess_bytes([str(_console_script_path()), "--version"], tmp_path)

    # Assert
    assert actual == expected


def test_module_cli_version_matches_contract_exact_bytes(tmp_path: Path) -> None:
    # Arrange
    expected = (EXIT_SUCCESS, _extract_contract_block("cli-version"), b"")

    # Act
    actual = _run_subprocess_bytes(
        [sys.executable, "-m", "polymarket_insider_tracker", "--version"],
        tmp_path,
    )

    # Assert
    assert actual == expected


def test_contract_banner_block_has_exact_expected_geometry() -> None:
    # Arrange
    raw = _extract_contract_block("cli-banner")

    # Act
    geometry = (len(raw), raw.count(b"\n"), b"\r" in raw)

    # Assert
    assert geometry == (664, 8, False)


def test_print_banner_matches_contract_exact_bytes() -> None:
    # Arrange
    expected = _extract_contract_block("cli-banner")

    # Act
    actual = _capture_banner_bytes()

    # Assert
    assert actual == expected


@pytest.mark.parametrize("document", MOVED_DOCS)
def test_readme_links_each_reference_once(document: Path) -> None:
    # Arrange
    target = document.relative_to(REPO_ROOT).as_posix()

    # Act
    links = [
        link for token in _parse_markdown(_read_text(README_PATH)) for link in _link_targets(token)
    ]

    # Assert
    assert links.count(target) == 1


def test_readme_line_three_states_the_promise_as_a_goal() -> None:
    # Arrange
    lines = _read_text(README_PATH).splitlines()

    # Act
    line_three = lines[2]

    # Assert
    assert line_three == README_GOAL


def test_readme_opens_with_the_goal_and_the_status_in_plain_sight() -> None:
    # Arrange
    readme_text = _read_text(README_PATH)

    # Act
    shown = _opens_in_plain_sight(readme_text)

    # Assert
    assert shown


@pytest.mark.parametrize("way", HIDDEN_ON_GITHUB)
@pytest.mark.parametrize("line", [README_GOAL, README_STATUS], ids=["goal", "status"])
def test_the_opening_check_fails_when_github_hides_a_line(line: str, way: str) -> None:
    # Arrange
    readme_text = _read_text(README_PATH).replace(line, hide(line, way), 1)

    # Act
    shown = _opens_in_plain_sight(readme_text)

    # Assert
    assert not shown


def test_the_opening_check_fails_when_an_invisible_formula_holds_the_words() -> None:
    # Arrange
    words = "Today: a research preview; by default"
    readme_text = _read_text(README_PATH).replace(words, f"$\\phantom{{{words}}}$", 1)

    # Act
    shown = _opens_in_plain_sight(readme_text)

    # Assert
    assert not shown


def test_the_opening_check_fails_when_the_whole_page_is_folded() -> None:
    # Arrange
    readme_text = hide(_read_text(README_PATH), "collapsed block")

    # Act
    shown = _opens_in_plain_sight(readme_text)

    # Assert
    assert not shown


def test_pyproject_description_matches_approved_headline() -> None:
    # Arrange
    project = _load_pyproject_project_table()

    # Act
    description = project.get("description")

    # Assert
    assert description == APPROVED_HEADLINE


def test_installed_distribution_summary_matches_approved_headline() -> None:
    # Arrange
    distribution = importlib.metadata.distribution(SCRIPT_NAME)

    # Act
    summary = distribution.metadata["Summary"]

    # Assert
    assert summary == APPROVED_HEADLINE


def test_package_docstring_matches_approved_headline() -> None:
    # Arrange
    module = polymarket_insider_tracker

    # Act
    docstring = module.__doc__

    # Assert
    assert docstring == APPROVED_HEADLINE


def test_help_short_description_matches_approved_headline() -> None:
    # Arrange
    help_text = render_help_text()

    # Act
    short_description = _parse_help_description(help_text)

    # Assert
    assert short_description == APPROVED_HEADLINE


def test_public_surfaces_contain_no_prohibited_claims_outside_the_readme_goal() -> None:
    # Arrange
    surfaces = _public_claim_surfaces()

    # Act
    hits = _prohibited_claim_hits(surfaces)

    # Assert
    assert hits == []


@pytest.mark.parametrize(
    ("surface", "text", "expected_claim"),
    [
        ("README.md", "before the\nmarket moves", "before the market moves"),
        ("README.md", "before the **market** moves", "before the market moves"),
        ("README.md", "*informed* money", "informed money"),
        ("README.md", "detect _insider_ activity", "detect insider"),
        ("README.md", "before the `market` moves", "before the market moves"),
        ("README.md", "before the <em>market</em> moves", "before the market moves"),
        (
            "docs/images/example-alert.svg",
            "<svg><text>before the <tspan>market</tspan>\nmoves</text></svg>",
            "before the market moves",
        ),
    ],
    ids=[
        "wrapped-line-break",
        "strong-emphasis",
        "italic-emphasis",
        "underscore-emphasis",
        "inline-code",
        "inline-html",
        "svg-tspan-wrapped",
    ],
)
def test_prohibited_claim_check_catches_wrapped_emphasized_and_svg_forms(
    surface: str, text: str, expected_claim: str
) -> None:
    # Arrange
    surfaces = {surface: text}

    # Act
    hits = _prohibited_claim_hits(surfaces)

    # Assert
    assert (surface, expected_claim) in hits


@pytest.mark.parametrize(
    ("surface", "text", "expected_claim"),
    [
        (
            "README.md",
            '<img src="docs/images/example-alert.svg" alt="informed money">',
            "informed money",
        ),
        (
            "README.md",
            'See <img src="docs/images/example-alert.svg" alt="before the\nmarket moves" /> here.',
            "before the market moves",
        ),
        (
            "README.md",
            '[overview](docs/scoring.md "before the market moves")',
            "before the market moves",
        ),
        (
            "README.md",
            '[overview][ref]\n\n[ref]: docs/scoring.md "informed money"',
            "informed money",
        ),
        (
            "README.md",
            '<a href="docs/scoring.md" title="detect insider activity">overview</a>',
            "detect insider",
        ),
        (
            "docs/images/example-alert.svg",
            '<svg aria-label="detect insider activity"><text>safe</text></svg>',
            "detect insider",
        ),
        (
            "docs/images/example-alert.svg",
            '<svg><g aria-label="informed\nmoney"><text>safe</text></g></svg>',
            "informed money",
        ),
    ],
    ids=[
        "html-img-alt-block",
        "html-img-alt-inline-wrapped",
        "markdown-link-title",
        "markdown-ref-link-title",
        "html-link-title",
        "svg-root-aria-label",
        "svg-nested-aria-label-wrapped",
    ],
)
def test_prohibited_claim_check_catches_hidden_attribute_text(
    surface: str, text: str, expected_claim: str
) -> None:
    # Arrange
    surfaces = {surface: text}

    # Act
    hits = _prohibited_claim_hits(surfaces)

    # Assert
    assert (surface, expected_claim) in hits


_HIDDEN_ATTR_TEMPLATES: tuple[tuple[str, str], ...] = (
    ("README.md", '<img src="docs/images/example-alert.svg" alt="{payload}">'),
    ("README.md", '[overview](docs/scoring.md "{payload}")'),
    ("docs/images/example-alert.svg", '<svg aria-label="{payload}"><text>safe</text></svg>'),
)
_CASE_TRANSFORMS: tuple[Callable[[str], str], ...] = (str.lower, str.upper, str.title)
_SAFE_ATTR_WORDS = st.text(alphabet="abcdefghijklmnopqrstuvwxyz0123456789 ", max_size=12)


@given(
    target=st.sampled_from(_HIDDEN_ATTR_TEMPLATES),
    claim=st.sampled_from(PROHIBITED_CLAIMS),
    separator=st.sampled_from([" ", "\n", "  \t "]),
    transform=st.sampled_from(_CASE_TRANSFORMS),
    prefix=_SAFE_ATTR_WORDS,
    suffix=_SAFE_ATTR_WORDS,
)
def test_prohibited_claim_check_property_catches_any_hidden_attribute_variant(
    target: tuple[str, str],
    claim: str,
    separator: str,
    transform: Callable[[str], str],
    prefix: str,
    suffix: str,
) -> None:
    # Arrange
    surface, template = target
    payload = f"{prefix} {transform(separator.join(claim.split()))} {suffix}"
    surfaces = {surface: template.format(payload=payload)}

    # Act
    hits = _prohibited_claim_hits(surfaces)

    # Assert
    assert (surface, claim) in hits


@pytest.mark.parametrize(
    ("surface", "text"),
    [
        ("README.md", 'before [the](docs/scoring.md "note") market moves'),
        ("README.md", 'before <a href="docs/scoring.md" title="note">the</a> market moves'),
        (
            "docs/images/example-alert.svg",
            '<svg><text>before the <tspan aria-label="note">market</tspan> moves</text></svg>',
        ),
    ],
    ids=["markdown-link-title", "html-link-title", "svg-tspan-aria-label"],
)
def test_benign_hidden_attribute_does_not_mask_visible_prohibited_claim(
    surface: str, text: str
) -> None:
    # Arrange
    surfaces = {surface: text}

    # Act
    hits = _prohibited_claim_hits(surfaces)

    # Assert
    assert (surface, "before the market moves") in hits


@pytest.mark.parametrize(
    ("text", "expected_claim"),
    [
        (
            "<svg><text><style>.x{fill:red}</style>before the market moves</text></svg>",
            "before the market moves",
        ),
        (
            '<svg xmlns="http://www.w3.org/2000/svg"><text>'
            "<style>.x{fill:red}</style>informed money</text></svg>",
            "informed money",
        ),
        (
            "<svg><text>before the <style>.x{fill:red}</style>market moves</text></svg>",
            "before the market moves",
        ),
        (
            "<svg><style>.x{fill:red}</style>detect\ninsider activity</svg>",
            "detect insider",
        ),
    ],
    ids=["plain-style-tail", "namespaced-style-tail", "split-around-style", "wrapped-style-tail"],
)
def test_prohibited_claim_check_catches_svg_text_directly_after_style(
    text: str, expected_claim: str
) -> None:
    # Arrange
    surface = "docs/images/example-alert.svg"
    surfaces = {surface: text}

    # Act
    hits = _prohibited_claim_hits(surfaces)

    # Assert
    assert (surface, expected_claim) in hits


@pytest.mark.parametrize(
    "text",
    [
        "<svg><text><style>/* before the market moves */ .x{fill:red}</style>safe text</text></svg>",
        '<svg xmlns="http://www.w3.org/2000/svg"><style>/* informed money */</style>'
        "<text>safe</text></svg>",
    ],
    ids=["plain-style-css", "namespaced-style-css"],
)
def test_prohibited_claim_check_ignores_css_inside_svg_style(text: str) -> None:
    # Arrange
    surfaces = {"docs/images/example-alert.svg": text}

    # Act
    hits = _prohibited_claim_hits(surfaces)

    # Assert
    assert hits == []


_SVG_STYLE_TAIL_TEMPLATES: tuple[str, ...] = (
    "<svg><text><style>.x{{fill:red}}</style>{payload}</text></svg>",
    '<svg xmlns="http://www.w3.org/2000/svg"><text><style>.x{{fill:red}}</style>{payload}</text></svg>',
)


@given(
    template=st.sampled_from(_SVG_STYLE_TAIL_TEMPLATES),
    claim=st.sampled_from(PROHIBITED_CLAIMS),
    separator=st.sampled_from([" ", "\n", "  \t "]),
    transform=st.sampled_from(_CASE_TRANSFORMS),
    prefix=_SAFE_ATTR_WORDS,
    suffix=_SAFE_ATTR_WORDS,
)
def test_prohibited_claim_check_property_catches_any_svg_style_tail_variant(
    template: str,
    claim: str,
    separator: str,
    transform: Callable[[str], str],
    prefix: str,
    suffix: str,
) -> None:
    # Arrange
    surface = "docs/images/example-alert.svg"
    payload = f"{prefix} {transform(separator.join(claim.split()))} {suffix}"
    surfaces = {surface: template.format(payload=payload)}

    # Act
    hits = _prohibited_claim_hits(surfaces)

    # Assert
    assert (surface, claim) in hits


@pytest.mark.parametrize(
    ("text", "expected_claim"),
    [
        (
            "<div>\n<!-- don't remove -->\nbefore the market moves\n<!-- won't fail -->\n</div>",
            "before the market moves",
        ),
        (
            "<div><!-- it's a note --><p>informed money</p><!-- can't show --></div>",
            "informed money",
        ),
        (
            '<div>\n<!-- say "draft -->\ndetect insider activity\n<!-- say "final -->\n</div>',
            "detect insider",
        ),
        (
            "<div>\n<!-- don't\nmultiline -->\nbefore the\nmarket moves\n"
            "<!-- won't\nend -->\n</div>",
            "before the market moves",
        ),
        (
            "<div><!-->before the market moves<!--></div>",
            "before the market moves",
        ),
    ],
    ids=[
        "apostrophe-comments-multiline-div",
        "apostrophe-comments-inline-paragraph",
        "double-quote-comments",
        "multiline-apostrophe-comments",
        "abrupt-empty-comments",
    ],
)
def test_prohibited_claim_check_catches_text_between_html_comments_with_quotes(
    text: str, expected_claim: str
) -> None:
    # Arrange
    surfaces = {"README.md": text}

    # Act
    hits = _prohibited_claim_hits(surfaces)

    # Assert
    assert ("README.md", expected_claim) in hits


@pytest.mark.parametrize(
    ("text", "expected_claim"),
    [
        (
            "<div>\n<!-- don't remove -->\n"
            '<img src="x.png" alt="before the market moves">\n'
            "<!-- won't fail -->\n</div>",
            "before the market moves",
        ),
        (
            "<div><!-- it's a note -->"
            '<a href="docs/scoring.md" title="informed money">read</a>'
            "<!-- can't show --></div>",
            "informed money",
        ),
        (
            '<div><!-- say "first -->'
            '<span aria-label="detect insider">note</span>'
            '<!-- say "second --></div>',
            "detect insider",
        ),
        (
            '<div><img src="x.png" alt="<!-- before the market moves -->"></div>',
            "before the market moves",
        ),
    ],
    ids=[
        "img-alt-apostrophe",
        "link-title-apostrophe",
        "span-aria-label-double-quote",
        "comment-syntax-inside-attr",
    ],
)
def test_prohibited_claim_check_catches_attributes_between_html_comments_with_quotes(
    text: str, expected_claim: str
) -> None:
    # Arrange
    surfaces = {"README.md": text}

    # Act
    hits = _prohibited_claim_hits(surfaces)

    # Assert
    assert ("README.md", expected_claim) in hits


@pytest.mark.parametrize(
    "text",
    [
        "<div><!-- don't say before the market moves -->safe</div>",
        "<div><!-- it's informed money --><!-- won't detect insider -->safe</div>",
        '<div><!-- don\'t <img src="x.png" alt="before the market moves"> --><!-- won\'t -->'
        "safe</div>",
    ],
    ids=["single-comment-claim", "paired-apostrophe-comment-claims", "commented-img-alt"],
)
def test_prohibited_claim_check_ignores_claims_inside_html_comments(text: str) -> None:
    # Arrange
    surfaces = {"README.md": text}

    # Act
    hits = _prohibited_claim_hits(surfaces)

    # Assert
    assert hits == []


_COMMENT_WRAPPED_TEMPLATES: tuple[str, ...] = (
    "<div>\n<!-- don{quote}t -->\n{payload}\n<!-- won{quote}t -->\n</div>",
    '<div><!-- it{quote}s --><img src="x.png" alt="{payload}"><!-- can{quote}t --></div>',
    '<div><!-- it{quote}s --><a href="docs/scoring.md" title="{payload}">x</a>'
    "<!-- can{quote}t --></div>",
    '<div><!-- it{quote}s --><span aria-label="{payload}">x</span><!-- can{quote}t --></div>',
)


@given(
    template=st.sampled_from(_COMMENT_WRAPPED_TEMPLATES),
    quote=st.sampled_from(["'", '"']),
    claim=st.sampled_from(PROHIBITED_CLAIMS),
    separator=st.sampled_from([" ", "\n", "  \t "]),
    transform=st.sampled_from(_CASE_TRANSFORMS),
    prefix=_SAFE_ATTR_WORDS,
    suffix=_SAFE_ATTR_WORDS,
)
def test_prohibited_claim_check_property_catches_content_between_quoted_html_comments(
    template: str,
    quote: str,
    claim: str,
    separator: str,
    transform: Callable[[str], str],
    prefix: str,
    suffix: str,
) -> None:
    # Arrange
    payload = f"{prefix} {transform(separator.join(claim.split()))} {suffix}"
    document = template.format(quote=quote, payload=payload)

    # Act
    hits = _prohibited_claim_hits({"README.md": document})

    # Assert
    assert ("README.md", claim) in hits


@pytest.mark.parametrize(
    "surface",
    [
        "docs/scoring.md",
        "docs/supported-runtime.md",
        "docs/verification-profiles.md",
        "docs/images/example-alert.svg",
        "docs/images/trade-to-alert.svg",
    ],
)
def test_public_claim_surfaces_include_moved_docs_and_images(surface: str) -> None:
    # Arrange / Act
    surfaces = _public_claim_surfaces()

    # Assert
    assert surface in surfaces


def test_readme_goal_exception_applies_only_to_line_three() -> None:
    # Arrange
    readme_text = f"# Title\n\nIntro line.\n\n{README_GOAL}\n"

    # Act
    hits = _prohibited_claim_hits({"README.md": _readme_without_goal_line(readme_text)})

    # Assert
    assert hits == [
        ("README.md", "before the market moves"),
        ("README.md", "informed money"),
    ]


def test_pyproject_mit_license_metadata_matches_contract() -> None:
    # Arrange
    project = _load_pyproject_project_table()

    # Act
    metadata = (project.get("license"), project.get("license-files"))

    # Assert
    assert metadata == ("MIT", ["LICENSE"])


def _option_flag_names(option_spelling: str) -> tuple[str, ...]:
    return tuple(part.strip().split(" ", 1)[0] for part in option_spelling.split(","))


def _union_flags(specs: Sequence[tuple[str, str, str]]) -> frozenset[str]:
    return frozenset(flag for option, _, _ in specs for flag in _option_flag_names(option))


def test_documented_cli_option_flags_match_registered_flags_help_and_contract() -> None:
    # Arrange
    registered = registered_flag_names()

    # Act
    documented_flags = _union_flags(_documented_cli_option_specs())
    help_flags = _union_flags(_parse_help_option_specs(render_help_text()))
    contract_flags = _union_flags(_contract_cli_option_specs())

    # Assert
    assert (documented_flags, help_flags, contract_flags) == (registered, registered, registered)


def test_documented_cli_option_specs_match_help_and_contract() -> None:
    # Arrange
    contract_help_specs = _contract_help_option_specs()

    # Act
    documented_specs = _documented_cli_option_specs()
    help_specs = _parse_help_option_specs(render_help_text())
    contract_table_specs = _contract_cli_option_specs()

    # Assert
    assert (documented_specs, help_specs, contract_table_specs) == (
        contract_help_specs,
        contract_help_specs,
        contract_help_specs,
    )


def test_cli_configurable_defaults_match_settings_and_env_table() -> None:
    # Arrange
    settings_defaults = _settings_cli_defaults()

    # Act
    documented_cli_defaults = _env_defaults_from_specs(_documented_cli_option_specs())
    help_defaults = _env_defaults_from_specs(_parse_help_option_specs(render_help_text()))
    contract_defaults = _env_defaults_from_specs(_contract_cli_option_specs())
    documented_env_defaults = _documented_env_table_defaults()

    # Assert
    assert (
        documented_cli_defaults,
        help_defaults,
        contract_defaults,
        documented_env_defaults,
    ) == (
        settings_defaults,
        settings_defaults,
        settings_defaults,
        settings_defaults,
    )


def test_documented_precedence_rule_matches_help_and_contract() -> None:
    # Arrange
    documented_cli_section = _section_text(_read_text(CONFIGURATION_PATH), "CLI Options")
    help_text = render_help_text()
    contract_precedence = _section_text(
        _read_text(CLI_CONTRACT_PATH),
        "2.1 Unconditional Precedence Rule (Valid CLI Flag Wins Over Invalid Environment / .env)",
    )

    # Act
    normalized_contract = " ".join(contract_precedence.split())
    presence = (
        PRECEDENCE_FORMULA in documented_cli_section,
        PRECEDENCE_FORMULA in help_text,
        "CLI flag > environment variable (process environment > .env file) > built-in default"
        in normalized_contract,
    )

    # Assert
    assert presence == (True, True, True)


def test_documented_exit_codes_match_help_and_contract() -> None:
    # Arrange
    contract_help_entries = _contract_help_exit_entries()
    expected_codes = EXPECTED_EXIT_CODES

    # Act
    documented_entries = _documented_exit_entries()
    help_entries = _parse_help_exit_entries(render_help_text())
    contract_table_codes = _contract_exit_codes()

    # Assert
    assert (
        documented_entries,
        help_entries,
        tuple(code for code, _ in contract_help_entries),
        contract_table_codes,
    ) == (
        contract_help_entries,
        contract_help_entries,
        expected_codes,
        expected_codes,
    )


def test_main_exit_code_constants_match_contract_and_configuration_docs() -> None:
    # Arrange
    runtime_codes = (
        EXIT_SUCCESS,
        EXIT_ERROR,
        EXIT_CONFIG_ERROR,
        EXIT_INTERRUPTED,
        EXIT_BROKEN_PIPE,
    )
    runtime_code_strs = {str(code) for code in runtime_codes}

    # Act
    documented_codes = {code for code, _ in _documented_exit_entries()}
    documented_match = (
        runtime_codes == (0, 1, 2, 130, 141)
        and runtime_code_strs.issubset(documented_codes)
        and runtime_code_strs.issubset(set(_contract_exit_codes()))
    )

    # Assert
    assert documented_match is True


def test_main_module_has_zero_argparse_imports() -> None:
    # Arrange
    main_path = MAIN_MODULE_PATH

    # Act
    imports = _imported_module_names(main_path)

    # Assert
    assert "argparse" not in imports


def test_main_module_does_not_define_create_parser() -> None:
    # Arrange
    module = cli_main_module

    # Act
    has_create_parser = hasattr(module, "create_parser")

    # Assert
    assert has_create_parser is False


def test_registered_flag_names_matches_contract_exact_set() -> None:
    # Arrange
    expected = EXPECTED_REGISTERED_FLAGS

    # Act
    actual = registered_flag_names()

    # Assert
    assert actual == expected


def _matching_substrings(text: str, needles: Sequence[str]) -> list[str]:
    normalized = _normalize_wrapped_text(text).lower()
    return [needle for needle in needles if needle in normalized]


def _missing_substrings(text: str, required: Sequence[str]) -> list[str]:
    normalized = _normalize_wrapped_text(text).lower()
    return [item for item in required if item.lower() not in normalized]


def _env_key_index(lines: Sequence[str], key: str) -> int:
    prefix = f"{key}="
    for idx, line in enumerate(lines):
        if line.startswith(prefix):
            return idx
    raise ValueError(f"Missing env key {key!r}")


def _env_comment_for_key(env_text: str, key: str) -> str:
    lines = env_text.splitlines()
    idx = _env_key_index(lines, key) - 1
    comments: list[str] = []
    while idx >= 0 and lines[idx].startswith("#"):
        comments.append(lines[idx].lstrip("#").strip())
        idx -= 1
    return _normalize_wrapped_text(" ".join(reversed(comments)))


def _spec_fr_section(spec_text: str, fr_id: str) -> str:
    marker = f"- **{fr_id}**"
    start = spec_text.index(marker)
    next_fr = spec_text.find("\n- **FR-", start + len(marker))
    end = len(spec_text) if next_fr == -1 else next_fr
    return _normalize_wrapped_text(spec_text[start:end])


@pytest.mark.parametrize("document", [README_PATH, *MOVED_DOCS])
def test_public_docs_reject_stale_v1_ingestion_strings(document: Path) -> None:
    # Arrange
    text = _read_text(document)

    # Act
    hits = _matching_substrings(text, STALE_V1_PUBLIC_DOC_STRINGS)

    # Assert
    assert hits == []


@pytest.mark.parametrize("document", [README_PATH, *MOVED_DOCS])
def test_public_docs_reject_exactly_once_delivery_claim(document: Path) -> None:
    # Arrange
    text = _read_text(document)

    # Act
    hits = _matching_substrings(text, ("exactly once", "exactly-once"))

    # Assert
    assert hits == []


def test_trade_ingestion_documents_v2_cursor_walk_mechanics() -> None:
    # Arrange
    section = _normalize_wrapped_text(_section_text(_read_text(INGESTION_PATH), "Trade Ingestion"))
    required = (
        f"{V2_PAGE_LIMIT:,}",
        str(MAX_WALK_PAGES),
        f"{MAX_WALK_ROWS:,}",
        "taker_only=false",
        "at most once",
        "callback",
        "not retried",
    )

    # Act
    missing = _missing_substrings(section, required)

    # Assert
    assert missing == []


def test_trade_ingestion_documents_v2_rate_budget_figures() -> None:
    # Arrange
    section = _normalize_wrapped_text(_section_text(_read_text(INGESTION_PATH), "Trade Ingestion"))
    required = (
        str(DEFAULT_MAX_ATTEMPTS),
        str(int(DEFAULT_WINDOW_SECONDS)),
        "300",
        "0.67%",
        "3.33%",
    )

    # Act
    missing = _missing_substrings(section, required)

    # Assert
    assert missing == []


def test_troubleshooting_points_to_the_v2_walk_limit() -> None:
    # Arrange
    section = _section_text(_read_text(TROUBLESHOOTING_PATH), "Troubleshooting")
    ingestion = _section_text(_read_text(INGESTION_PATH), "Trade Ingestion")
    required = (str(MAX_WALK_PAGES), f"{V2_PAGE_LIMIT:,}", f"{MAX_WALK_ROWS:,}")

    # Act
    links_to_limit = "](trade-ingestion.md#trade-ingestion)" in section
    missing = _missing_substrings(_normalize_wrapped_text(ingestion), required)

    # Assert
    assert (links_to_limit, missing) == (True, [])


def test_config_poll_interval_description_matches_v2_rate_budget() -> None:
    # Arrange
    description = PolymarketSettings.model_fields["trades_poll_interval_seconds"].description or ""
    required = ("300", "0.67%", "3.33%", str(DEFAULT_MAX_ATTEMPTS))

    # Act
    issues = (
        _missing_substrings(description, required),
        _matching_substrings(description, ("5% of the limit", "200")),
    )

    # Assert
    assert issues == ([], [])


def test_env_example_poll_interval_comment_matches_v2_rate_budget() -> None:
    # Arrange
    comment = _env_comment_for_key(
        _read_text(ENV_EXAMPLE_PATH), "POLYMARKET_TRADES_POLL_INTERVAL_SECONDS"
    )
    required = ("300", "0.67%", "3.33%", str(DEFAULT_MAX_ATTEMPTS))

    # Act
    issues = (
        _missing_substrings(comment, required),
        _matching_substrings(comment, ("about 1%", "200")),
    )

    # Assert
    assert issues == ([], [])


def test_contributor_docs_reject_stale_v1_and_exactly_once_strings() -> None:
    # Arrange
    docs = {
        "AGENTS.md": _read_text(AGENTS_PATH),
        "CHANGELOG.md": _read_text(CHANGELOG_PATH),
    }

    # Act
    hits = [
        (name, match)
        for name, text in docs.items()
        for match in _matching_substrings(text, STALE_V1_CONTRIBUTOR_STRINGS)
    ]

    # Assert
    assert hits == []


def test_agents_md_documents_v2_ingestion_and_at_most_once() -> None:
    # Arrange
    text = _normalize_wrapped_text(_read_text(AGENTS_PATH))
    required = (
        str(MAX_WALK_PAGES),
        f"{V2_PAGE_LIMIT:,}",
        str(DEFAULT_MAX_ATTEMPTS),
        "300",
        "0.67%",
        "3.33%",
        "taker_only",
        "at-most-once",
        "not retried",
    )

    # Act
    missing = _missing_substrings(text, required)

    # Assert
    assert missing == []


def test_changelog_documents_v2_ingestion_and_at_most_once() -> None:
    # Arrange
    text = _normalize_wrapped_text(_read_text(CHANGELOG_PATH))
    required = (
        str(MAX_WALK_PAGES),
        f"{V2_PAGE_LIMIT:,}",
        f"{MAX_WALK_ROWS:,}",
        str(DEFAULT_MAX_ATTEMPTS),
        "300",
        "0.67%",
        "3.33%",
        "taker_only=false",
        "at-most-once",
        "not retried",
    )

    # Act
    missing = _missing_substrings(text, required)

    # Assert
    assert missing == []


def test_spec_005_fr034_documents_at_most_once_on_callback_failure() -> None:
    # Arrange
    fr_section = _spec_fr_section(_read_text(SPEC_005_PATH), "FR-034")
    normative = fr_section.split("Source:", 1)[0]

    # Act
    issues = (
        _missing_substrings(normative, ("at most once", "callback", "not retried")),
        _matching_substrings(normative, ("exactly once", "exactly-once")),
    )

    # Assert
    assert issues == ([], [])


def _funding_chains_description(readme_text: str) -> str:
    rows = _tables_by_heading(readme_text)["What It Detects"]
    for row in rows:
        if "funding chains" in row["Capability"].lower():
            return _normalize_markdown_text(row["Description"])
    raise ValueError("Missing Funding Chains row in What It Detects table")


def _outbound_alert_table_headers(alert_data: str) -> tuple[str, ...]:
    rows = _tables_by_heading(alert_data)["Outbound Alert Data"]
    if not rows:
        return ()
    return tuple(rows[0].keys())


@pytest.mark.parametrize("document", [README_PATH, *MOVED_DOCS])
def test_public_docs_reject_matic_transfer_tracing_claim(document: Path) -> None:
    # Arrange
    text = _read_text(document)

    # Act
    hits = _matching_substrings(text, STALE_MATIC_TRACING_STRINGS)

    # Assert
    assert hits == []


def test_readme_funding_chains_row_documents_erc20_usdc_only_tracing() -> None:
    # Arrange
    description = _funding_chains_description(_read_text(README_PATH))
    required = ("erc20 usdc", "usdc.e", "native usdc", "not traced", "profiler/funding.py")

    # Act
    missing = _missing_substrings(description, required)

    # Assert
    assert missing == []


def test_funding_module_docstring_documents_erc20_usdc_only_tracing() -> None:
    # Arrange
    docstring = funding_module.__doc__ or ""
    required = ("erc20 usdc", "usdc.e", "native usdc", "not traced")

    # Act
    issues = (
        _missing_substrings(docstring, required),
        _matching_substrings(docstring, STALE_MATIC_TRACING_STRINGS),
    )

    # Assert
    assert issues == ([], [])


def test_outbound_alert_data_table_lists_discord_and_telegram_columns() -> None:
    # Arrange
    expected = (
        "Category",
        "Discord Webhook Payload (`embeds[0]`)",
        "Telegram Bot API Payload (`sendMessage` JSON)",
    )

    # Act
    actual = _outbound_alert_table_headers(_read_text(ALERT_DATA_PATH))

    # Assert
    assert actual == expected


def test_outbound_alert_data_discloses_hosts_and_transmitted_fields() -> None:
    # Arrange
    section = _section_text(_read_text(ALERT_DATA_PATH), "Outbound Alert Data")
    telegram_host = urlsplit(TELEGRAM_API_BASE).hostname or ""
    polygonscan_prefix = POLYGONSCAN_ADDRESS_URL.split("{", 1)[0]
    polymarket_prefix = POLYMARKET_MARKET_URL.split("{", 1)[0]
    required = (
        telegram_host,
        "discord_webhook_url",
        "telegram_bot_token",
        "telegram_chat_id",
        "disable_web_page_preview",
        "full 42-character wallet address",
        polygonscan_prefix,
        polymarket_prefix,
        "size vs 24h volume",
        "risk score",
        "confidence",
        RESEARCH_DISCLAIMER,
    )

    # Act
    missing = _missing_substrings(section, required)

    # Assert
    assert missing == []


def test_outbound_alert_data_discloses_never_sent_fields() -> None:
    # Arrange
    section = _section_text(_read_text(ALERT_DATA_PATH), "Outbound Alert Data")
    required = (
        "never sent",
        "database_url",
        "redis_url",
        "polygon_rpc_url",
        "polygon_fallback_rpc_url",
        "polymarket_api_key",
        "polymarket_ws_url",
        "funding-chain enrichment",
        "transaction_hash",
        "condition_id",
        "evidence document",
    )

    # Act
    missing = _missing_substrings(section, required)

    # Assert
    assert missing == []


def _runtime_settings_aliases() -> set[str]:
    nested = [
        field.annotation
        for field in Settings.model_fields.values()
        if isinstance(field.annotation, type) and issubclass(field.annotation, BaseSettings)
    ]
    models: list[type[BaseSettings]] = [Settings, *nested]
    return {alias for model in models for alias in _model_aliases(model)}


def _model_aliases(model: type[BaseSettings]) -> set[str]:
    return {field.alias for field in model.model_fields.values() if field.alias}


def test_runtime_settings_aliases_are_in_environment_table() -> None:
    aliases = _runtime_settings_aliases()
    rows = _tables_by_heading(_read_text(CONFIGURATION_PATH))["Environment Variables"]
    documented = {_strip_markdown_code(row["Variable"]) for row in rows}
    assert aliases <= documented


def test_runtime_settings_aliases_are_in_env_example() -> None:
    aliases = _runtime_settings_aliases()
    documented = set(re.findall(r"\b[A-Z][A-Z0-9_]+\b", _read_text(ENV_EXAMPLE_PATH)))
    assert aliases <= documented
