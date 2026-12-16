"""Regression for the continuity story's incidental database health probe."""

import asyncio

import pytest

from polymarket_insider_tracker.ingestor.health import ComponentStatus
from polymarket_insider_tracker.pipeline import Pipeline
from tests.stories._boundaries import Boundaries
from tests.stories._harness import HttpAnswer, StoryClient
from tests.stories.conftest import StoryAppFactory, boundaries, story_app, story_backends
from tests.stories.test_pipeline_continuity import (
    test_an_unprovable_page_freezes_the_boundary_and_is_visible_as_degraded as continuity_story,
)

__all__ = ["boundaries", "story_app", "story_backends"]


async def test_continuity_story_is_independent_of_database_probe_latency(
    story_app: StoryAppFactory, boundaries: Boundaries, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Arrange
    original_health = StoryClient.health
    health_started = False

    async def stalled_during_health(_pipeline: Pipeline) -> ComponentStatus:
        if health_started:
            await asyncio.Event().wait()
        return ComponentStatus(status="up")

    async def health_with_stalled_database(client: StoryClient) -> HttpAnswer:
        nonlocal health_started
        health_started = True
        return await original_health(client)

    monkeypatch.setattr(Pipeline, "_check_database", stalled_during_health)
    monkeypatch.setattr(StoryClient, "health", health_with_stalled_database)

    # Act / Assert: the complete story retains all its assertions.
    await continuity_story(story_app, boundaries)
