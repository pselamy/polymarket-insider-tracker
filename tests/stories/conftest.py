"""Story-suite fixtures and the clause markers the fail-closed story gate reads.

Every story test carries ``@pytest.mark.story("<STORY-ID>.AC-<N>", ...)``. The clause IDs and the
configuration the test executed in (``hermetic`` or ``services``) are written into the JUnit XML
as test properties, so ``scripts/story_gate.py`` certifies clauses from *executed* results.
"""

from __future__ import annotations

from collections.abc import AsyncGenerator, Callable
from contextlib import AbstractAsyncContextManager
from pathlib import Path

import pytest
from tests.stories._backends import (
    StoryBackends,
    hermetic_backends,
    service_backends,
    story_config,
)
from tests.stories._boundaries import Boundaries, install_boundaries, new_boundaries
from tests.stories._harness import StoryApp, bind_settings, started_app

from polymarket_insider_tracker.config import Settings

__all__ = ["pytest_configure", "pytest_runtest_setup"]

STORY_MARKER = "story"
FIXED_CONFIG_MARKER = "story_fixed_config"
CLAUSE_PROPERTY = "story_clause"
CONFIG_PROPERTY = "story_config"

StoryAppFactory = Callable[[Settings], AbstractAsyncContextManager[StoryApp]]


def pytest_configure(config: pytest.Config) -> None:
    """Register the story markers."""
    config.addinivalue_line("markers", f"{STORY_MARKER}(*clauses): story acceptance clauses")
    config.addinivalue_line(
        "markers", f"{FIXED_CONFIG_MARKER}(name): a witness that always runs on hermetic fakes"
    )


def executed_config(item: pytest.Item) -> str:
    """The configuration the item really exercised: its fixed one, else this process's."""
    fixed = item.get_closest_marker(FIXED_CONFIG_MARKER)
    return str(fixed.args[0]) if fixed is not None else story_config()


def story_clauses(item: pytest.Item) -> list[str]:
    """Every clause ID the item's ``story`` markers name, in declaration order."""
    return [str(clause) for mark in item.iter_markers(STORY_MARKER) for clause in mark.args]


def pytest_runtest_setup(item: pytest.Item) -> None:
    """Write the executed clause IDs and configuration into the JUnit properties."""
    for clause in story_clauses(item):
        item.user_properties.append((CLAUSE_PROPERTY, clause))
    item.user_properties.append((CONFIG_PROPERTY, executed_config(item)))


@pytest.fixture
async def story_backends(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> AsyncGenerator[StoryBackends]:
    """Hermetic backends, or fail-closed real PostgreSQL + Redis under ``RUN_SERVICE_TESTS=1``."""
    if story_config() == "services":
        async with service_backends(monkeypatch) as backends:
            yield backends
        return
    async with hermetic_backends(tmp_path) as backends:
        yield backends


@pytest.fixture
def boundaries(monkeypatch: pytest.MonkeyPatch, story_backends: StoryBackends) -> Boundaries:
    """The story's outer boundaries, installed at the production construction names."""
    installed = new_boundaries()
    install_boundaries(monkeypatch, installed, story_backends)
    return installed


@pytest.fixture
def story_app(boundaries: Boundaries, story_backends: StoryBackends) -> StoryAppFactory:
    """Start the production pipeline from ``settings`` on the story boundaries."""

    def start(settings: Settings) -> AbstractAsyncContextManager[StoryApp]:
        return started_app(bind_settings(settings, story_backends), boundaries, story_backends)

    return start
