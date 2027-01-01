"""Offline host-blocking contract for the quick-start timing workflow (#476)."""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import pytest
import yaml

REPOSITORY_ROOT = Path(__file__).parents[2]
WORKFLOW_PATH = REPOSITORY_ROOT / ".github" / "workflows" / "quickstart-timing.yml"
ENV_EXAMPLE_PATH = REPOSITORY_ROOT / ".env.example"
TROUBLESHOOTING_PATH = REPOSITORY_ROOT / "docs" / "troubleshooting.md"

HOSTS_WRITE_PATTERN = re.compile(
    r"printf\s+'%s\\n'\s+'0\.0\.0\.0\s+([^']+)'\s*\|\s*sudo\s+tee\s+-a\s+/etc/hosts"
)
HOSTS_LOOP_PATTERN = re.compile(r"for\s+host\s+in\s+([^;]+);\s*do")
HTTPS_URL_PATTERN = re.compile(r"https://[^\s)`'\"]+")

CORE_SERVICE_HOSTS = (
    "polymarket.com",
    "data-api.polymarket.com",
    "clob.polymarket.com",
    "gamma-api.polymarket.com",
    "discord.com",
    "discordapp.com",
    "api.telegram.org",
)
RETIRING_POLYGON_HOSTS = (
    "polygon-rpc.com",
    "polygon-bor.publicnode.com",
)
PROPOSED_POLYGON_HOSTS = (
    "polygon-bor-rpc.publicnode.com",
    "polygon.gateway.tenderly.co",
)


def _load_workflow() -> dict[str, Any]:
    text = WORKFLOW_PATH.read_text(encoding="utf-8")
    loader = yaml.BaseLoader(text)
    try:
        loaded: dict[str, Any] = loader.get_single_data()
    finally:
        loader.dispose()
    return loaded


def _prerequisites_script() -> str:
    steps: list[dict[str, Any]] = _load_workflow()["jobs"]["timing"]["steps"]
    step = next(item for item in steps if item.get("name") == "Prepare untimed prerequisites")
    return str(step["run"])


def _extract_hosts(script: str, pattern: re.Pattern[str]) -> tuple[str, ...]:
    match = pattern.search(script)
    if match is None:
        return ()
    return tuple(match.group(1).split())


def _documented_polygon_hosts() -> set[str]:
    env_lines = [
        line
        for line in ENV_EXAMPLE_PATH.read_text(encoding="utf-8").splitlines()
        if line.startswith("POLYGON_")
    ]
    troubleshooting = TROUBLESHOOTING_PATH.read_text(encoding="utf-8")
    polygon_section = troubleshooting.split("**Polygon RPC availability**", 1)[1]
    urls: list[str] = HTTPS_URL_PATTERN.findall("\n".join(env_lines) + "\n" + polygon_section)
    return {host for url in urls if (host := urlsplit(url).hostname) is not None}


def test_quickstart_hosts_entry_and_verification_loop_match() -> None:
    # Arrange
    script = _prerequisites_script()

    # Act
    blocked = _extract_hosts(script, HOSTS_WRITE_PATTERN)
    verified = _extract_hosts(script, HOSTS_LOOP_PATTERN)

    # Assert
    assert blocked == verified


@pytest.mark.parametrize("host", CORE_SERVICE_HOSTS)
def test_quickstart_blocks_and_verifies_core_service_hosts(host: str) -> None:
    # Arrange
    script = _prerequisites_script()

    # Act
    blocked_and_verified = set(_extract_hosts(script, HOSTS_WRITE_PATTERN)) & set(
        _extract_hosts(script, HOSTS_LOOP_PATTERN)
    )

    # Assert
    assert host in blocked_and_verified


@pytest.mark.parametrize("host", RETIRING_POLYGON_HOSTS)
def test_quickstart_blocks_and_verifies_retiring_polygon_hosts(host: str) -> None:
    # Arrange
    script = _prerequisites_script()

    # Act
    blocked_and_verified = set(_extract_hosts(script, HOSTS_WRITE_PATTERN)) & set(
        _extract_hosts(script, HOSTS_LOOP_PATTERN)
    )

    # Assert
    assert host in blocked_and_verified


@pytest.mark.parametrize("host", PROPOSED_POLYGON_HOSTS)
def test_quickstart_blocks_and_verifies_proposed_polygon_hosts(host: str) -> None:
    # Arrange
    script = _prerequisites_script()

    # Act
    blocked_and_verified = set(_extract_hosts(script, HOSTS_WRITE_PATTERN)) & set(
        _extract_hosts(script, HOSTS_LOOP_PATTERN)
    )

    # Assert
    assert host in blocked_and_verified


def test_quickstart_blocks_every_documented_polygon_rpc_host() -> None:
    # Arrange
    script = _prerequisites_script()
    documented = _documented_polygon_hosts()

    # Act
    blocked_and_verified = set(_extract_hosts(script, HOSTS_WRITE_PATTERN)) & set(
        _extract_hosts(script, HOSTS_LOOP_PATTERN)
    )

    # Assert
    assert documented <= blocked_and_verified
