"""Keep local service port defaults consistent and collision-free."""

import re
from pathlib import Path

import pytest
import yaml
from hypothesis import given
from hypothesis import strategies as st

from polymarket_insider_tracker.config import Settings

ROOT = Path(__file__).resolve().parents[1]
PORTS = (
    ("postgres", "POSTGRES_PORT", "PostgreSQL 15", 5432),
    ("redis", "REDIS_PORT", "Redis 7", 6379),
    ("adminer", "ADMINER_PORT", "Adminer", 8081),
    ("redis-insight", "REDIS_INSIGHT_PORT", "RedisInsight", 5540),
)


def compose_ports() -> dict[str, int]:
    compose = yaml.safe_load((ROOT / "docker-compose.yml").read_text())
    return {
        name: int(re.findall(r":-(\d+)", compose["services"][name]["ports"][0])[0])
        for name, _, _, _ in PORTS
    }


@pytest.mark.parametrize(("service", "variable", "label", "expected"), PORTS)
def test_compose_env_and_service_docs_port_defaults_agree(
    service: str, variable: str, label: str, expected: int
) -> None:
    # Arrange
    env = dict(
        line.split("=", 1)
        for line in (ROOT / ".env.example").read_text().splitlines()
        if "=" in line and not line.startswith("#")
    )
    services = (ROOT / "docs/service-checks.md").read_text()
    # Act
    documented = int(re.findall(rf"\| {re.escape(label)} \| (\d+) \|", services)[0])

    # Assert
    assert (compose_ports()[service], int(env[variable]), documented) == (expected,) * 3


def test_health_port_default_matches_env_and_configuration_docs() -> None:
    # Arrange
    env = (ROOT / ".env.example").read_text()
    configuration = (ROOT / "docs/configuration.md").read_text()
    # Act
    env_port = int(re.findall(r"^HEALTH_PORT=(\d+)$", env, re.MULTILINE)[0])
    documented_port = int(re.findall(r"\| `HEALTH_PORT` \| No \| `(\d+)`", configuration)[0])

    # Assert
    assert (Settings.model_fields["health_port"].default, env_port, documented_port) == (8080,) * 3


@given(st.permutations(["postgres", "redis", "adminer", "redis-insight", "health"]))
def test_all_default_ports_are_pairwise_distinct(order: list[str]) -> None:
    ports = compose_ports() | {"health": Settings.model_fields["health_port"].default}
    ordered = [ports[name] for name in order]

    assert len(set(ordered)) == len(ordered)
