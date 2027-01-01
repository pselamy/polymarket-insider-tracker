"""Regression for the quiet-market story's database probe wall-clock independence (#522)."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable

import pytest

from polymarket_insider_tracker.ingestor.health import COMPONENT_CHECK_TIMEOUT_SECONDS
from tests.stories._boundaries import Boundaries
from tests.stories._harness import HttpAnswer, StoryClient
from tests.stories.conftest import StoryAppFactory, boundaries, story_app, story_backends
from tests.stories.test_api_http import (
    test_health_separates_acquisition_and_trade_freshness_for_a_quiet_market as quiet_market_story,
)

__all__ = ["boundaries", "story_app", "story_backends"]


class _SlowFirstReadyDatabaseCheck:
    """Delays the first /ready database session past the 90 ms probe timeout."""

    def __init__(self, original_ready: Callable[[StoryClient], Awaitable[HttpAnswer]]) -> None:
        self._original_ready = original_ready
        self._arm_delay = False
        self.delayed_probes = 0

    async def check_outage(self) -> None:
        if not self._arm_delay:
            return
        self._arm_delay = False
        self.delayed_probes += 1
        await asyncio.sleep(COMPONENT_CHECK_TIMEOUT_SECONDS + 0.05)

    async def ready(self, client: StoryClient) -> HttpAnswer:
        if self.delayed_probes == 0:
            self._arm_delay = True
        return await self._original_ready(client)


async def test_quiet_market_story_is_independent_of_database_probe_wall_clock_latency(
    story_app: StoryAppFactory, boundaries: Boundaries, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Arrange
    probe = _SlowFirstReadyDatabaseCheck(StoryClient.ready)

    async def ready_hook(client: StoryClient) -> HttpAnswer:
        return await probe.ready(client)

    monkeypatch.setattr(boundaries.database_outage, "check", probe.check_outage)
    monkeypatch.setattr(StoryClient, "ready", ready_hook)

    # Act
    await quiet_market_story(story_app, boundaries)

    # Assert
    assert probe.delayed_probes == 1
