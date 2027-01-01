"""Link, version, command, and scoring parity for moved README reference docs (#462)."""

from __future__ import annotations

import re
import tomllib
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import pytest
import yaml
from markdown_it import MarkdownIt

from polymarket_insider_tracker.detector.fresh_wallet import (
    DEFAULT_FRESH_TRANSACTION_BOUNDARY,
    DEFAULT_MIN_TRADE_SIZE,
)
from polymarket_insider_tracker.detector.scorer import (
    DEFAULT_ALERT_THRESHOLD,
    DEFAULT_WEIGHTS,
    MULTI_SIGNAL_BONUS_2,
)
from polymarket_insider_tracker.detector.scoring_config import VERSION_004_1
from polymarket_insider_tracker.detector.size_anomaly import (
    DEFAULT_NICHE_MIN_TRADE_SIZE,
    DEFAULT_NICHE_VOLUME_THRESHOLD,
    NICHE_MULTIPLIER,
)
from polymarket_insider_tracker.detector.volume_state import (
    NICHE_PRONE_CATEGORIES,
    RECENCY_SECONDS,
)
from tests.tooling.module_loading import load_module

REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
README_PATH = REPOSITORY_ROOT / "README.md"
SUPPORTED_RUNTIME_PATH = REPOSITORY_ROOT / "docs" / "supported-runtime.md"
VERIFICATION_PROFILES_PATH = REPOSITORY_ROOT / "docs" / "verification-profiles.md"
SCORING_PATH = REPOSITORY_ROOT / "docs" / "scoring.md"
PYPROJECT_PATH = REPOSITORY_ROOT / "pyproject.toml"
CI_WORKFLOW_PATH = REPOSITORY_ROOT / ".github" / "workflows" / "ci.yml"
VERIFIER_PATH = REPOSITORY_ROOT / "scripts" / "verify.py"

REFERENCE_DOCS = (
    SUPPORTED_RUNTIME_PATH,
    VERIFICATION_PROFILES_PATH,
    SCORING_PATH,
)

CANONICAL_LINKS: tuple[tuple[Path, str], ...] = (
    (SUPPORTED_RUNTIME_PATH, "../specs/002-reproducible-runtime/contracts/runtime-verification.md"),
    (SUPPORTED_RUNTIME_PATH, "../specs/002-reproducible-runtime/quickstart.md"),
    (
        VERIFICATION_PROFILES_PATH,
        "../specs/002-reproducible-runtime/contracts/runtime-verification.md",
    ),
    (VERIFICATION_PROFILES_PATH, "relentless-ci-adoption.md"),
    (SCORING_PATH, "../specs/004-truthful-detection-contract/contracts/scoring-config.md"),
    (SCORING_PATH, "../specs/004-truthful-detection-contract/spec.md"),
    (SCORING_PATH, "configuration.md"),
)

RELENTLESS_CI_COMMAND = "uv run --locked --group dev python -m quality.verify"
PROFILE_COMMANDS = (
    "uv run python scripts/verify.py --profile static",
    "uv run python scripts/verify.py --profile compatibility",
    "uv run --env-file .env python scripts/verify.py --profile services",
    "uv run --env-file .env python scripts/verify.py --profile all",
    RELENTLESS_CI_COMMAND,
)
DIRECT_GATE_IDS = ("pyright", "vulture", "complexipy")
PROHIBITED_CLAIMS = ("before the market moves", "informed money", "detect insider")
STALE_CLAIMS = ("usdc/matic", "matic transfer tracing", "exactly once", "offset=10000")


def _token_links(token: Any) -> list[str]:
    if token.type != "inline":
        return []
    return [
        href
        for child in token.children or ()
        if child.type == "link_open" and isinstance(href := child.attrGet("href"), str)
    ]


def _markdown_links(path: Path) -> list[str]:
    tokens = MarkdownIt("commonmark").parse(path.read_text(encoding="utf-8"))
    return [href for token in tokens for href in _token_links(token)]


def _local_target_exists(path: Path, href: str) -> bool:
    parsed = urlsplit(href)
    if parsed.scheme in {"http", "https", "mailto"} or not parsed.path:
        return True
    target = (path.parent / parsed.path).resolve()
    return target.is_relative_to(REPOSITORY_ROOT) and target.exists()


def _local_targets_exist(path: Path) -> bool:
    return all(_local_target_exists(path, href) for href in _markdown_links(path))


def _ci_workflow() -> dict[str, Any]:
    with CI_WORKFLOW_PATH.open(encoding="utf-8") as handle:
        loaded: dict[str, Any] = yaml.safe_load(handle)
    return loaded


def _pyproject() -> dict[str, Any]:
    return tomllib.loads(PYPROJECT_PATH.read_text(encoding="utf-8"))


def _normalized(text: str) -> str:
    return re.sub(r"\s+", " ", text).casefold()


@pytest.mark.parametrize("document", REFERENCE_DOCS)
def test_readme_links_moved_reference_document(document: Path) -> None:
    # Arrange
    expected = document.relative_to(REPOSITORY_ROOT).as_posix()

    # Act
    links = _markdown_links(README_PATH)

    # Assert
    assert expected in links


@pytest.mark.parametrize("document", REFERENCE_DOCS)
def test_moved_reference_local_links_resolve(document: Path) -> None:
    # Arrange / Act
    all_exist = _local_targets_exist(document)

    # Assert
    assert all_exist


@pytest.mark.parametrize(("document", "target"), CANONICAL_LINKS)
def test_moved_reference_links_canonical_contract(document: Path, target: str) -> None:
    # Arrange / Act
    links = _markdown_links(document)

    # Assert
    assert target in links


def test_supported_runtime_matches_pyproject_and_ci_pins() -> None:
    # Arrange
    text = SUPPORTED_RUNTIME_PATH.read_text(encoding="utf-8")
    pyproject = _pyproject()
    ci = _ci_workflow()
    uv_step = next(
        step
        for step in ci["jobs"]["static"]["steps"]
        if "astral-sh/setup-uv@" in str(step.get("uses", ""))
    )
    pythons: list[str] = ci["jobs"]["compatibility"]["strategy"]["matrix"]["python-version"]
    required_fragments = (
        *pythons,
        str(pyproject["tool"]["uv"]["required-version"]),
        str(uv_step["with"]["version"]),
        "Ubuntu 24.04",
    )

    # Act
    missing = [item for item in required_fragments if item not in text]

    # Assert
    assert missing == []


@pytest.mark.parametrize("command", PROFILE_COMMANDS)
def test_verification_profiles_documents_required_commands(command: str) -> None:
    # Arrange
    text = VERIFICATION_PROFILES_PATH.read_text(encoding="utf-8")

    # Act
    present = command in text

    # Assert
    assert present


@pytest.mark.parametrize("gate_id", DIRECT_GATE_IDS)
def test_verification_profiles_matches_direct_gate_commands(gate_id: str) -> None:
    # Arrange
    verifier = load_module("verify_for_ref_docs", VERIFIER_PATH)
    expected = dict(verifier.DIRECT_GATE_COMMANDS)[gate_id]

    # Act
    text = VERIFICATION_PROFILES_PATH.read_text(encoding="utf-8")

    # Assert
    assert expected in text


def test_scoring_reference_preserves_live_thresholds_weights_and_caveats() -> None:
    # Arrange
    text = SCORING_PATH.read_text(encoding="utf-8")
    expected_fragments = (
        f"{DEFAULT_ALERT_THRESHOLD:.2f}",
        "0.450",
        f"fresh_wallet: {DEFAULT_WEIGHTS['fresh_wallet']:.2f}",
        f"size_anomaly: {DEFAULT_WEIGHTS['size_anomaly']:.2f}",
        f"niche_market: {DEFAULT_WEIGHTS['niche_market']:.2f}",
        f"{MULTI_SIGNAL_BONUS_2:.1f}x",
        f"{NICHE_MULTIPLIER:.1f}x",
        f"${int(DEFAULT_NICHE_VOLUME_THRESHOLD):,}",
        f"${int(DEFAULT_NICHE_MIN_TRADE_SIZE):,}",
        f"${int(DEFAULT_MIN_TRADE_SIZE):,}",
        f"< {DEFAULT_FRESH_TRANSACTION_BOUNDARY}",
        f"{RECENCY_SECONDS} s",
        VERSION_004_1,
        *sorted(NICHE_PRONE_CATEGORIES),
        "ERC20 USDC",
        "native MATIC transfers are not traced",
        "default alert path unreachable",
    )

    # Act
    missing = [item for item in expected_fragments if item not in text]

    # Assert
    assert missing == []


@pytest.mark.parametrize("document", REFERENCE_DOCS)
def test_moved_reference_docs_contain_no_prohibited_or_stale_claims(document: Path) -> None:
    # Arrange
    body = _normalized(document.read_text(encoding="utf-8"))
    forbidden = (*PROHIBITED_CLAIMS, *STALE_CLAIMS)

    # Act
    hits = [phrase for phrase in forbidden if phrase in body]

    # Assert
    assert hits == []
