"""Construction and walk limits for v2 acquisition."""

import asyncio

import httpx
import pytest
from hypothesis import given
from hypothesis import strategies as st

from polymarket_insider_tracker.ingestor.acquisition import V2TradesSource
from polymarket_insider_tracker.ingestor.v2_cursor_walk import MAX_WALK_PAGES, CursorWalk
from tests.fakes import FakeCursorFeed, v2_envelope
from tests.ingestor._v2_walk_harness import END, START, build_walk


@pytest.mark.parametrize("max_pages", [0, 21])
def test_cursor_walk_rejects_out_of_range_limit(max_pages: int) -> None:
    # Arrange
    feed = FakeCursorFeed({})

    # Act / Assert
    with pytest.raises(ValueError):
        CursorWalk(feed, max_pages=max_pages)


@pytest.mark.parametrize("max_pages", [1, 20])
def test_cursor_walk_accepts_boundary_limit(max_pages: int) -> None:
    # Arrange
    feed = FakeCursorFeed({})

    # Act
    walk = CursorWalk(feed, max_pages=max_pages)

    # Assert
    assert isinstance(walk, CursorWalk)


@pytest.mark.parametrize("max_pages", [0, 21])
async def test_source_rejects_out_of_range_limit(max_pages: int) -> None:
    # Arrange
    async with httpx.AsyncClient() as client:
        # Act / Assert
        with pytest.raises(ValueError):
            V2TradesSource(client, url="https://example.test", coverage="all", max_pages=max_pages)


@pytest.mark.parametrize("max_pages", [1, 20])
async def test_source_accepts_boundary_limit(max_pages: int) -> None:
    # Arrange
    async with httpx.AsyncClient() as client:
        # Act
        source = V2TradesSource(
            client, url="https://example.test", coverage="all", max_pages=max_pages
        )

        # Assert
        assert isinstance(source, V2TradesSource)


@given(st.integers(min_value=1, max_value=MAX_WALK_PAGES))
def test_walk_never_exceeds_accepted_limit(max_pages: int) -> None:
    # Arrange
    pages: dict[str | None, object] = {
        None if index == 0 else f"c{index - 1}": v2_envelope([], next_cursor=f"c{index}")
        for index in range(MAX_WALK_PAGES)
    }
    harness = build_walk(FakeCursorFeed(pages), max_pages=max_pages)

    # Act
    result = asyncio.run(harness.walk.run(taker_only=False, start=START, end=END))

    # Assert
    assert result.pages_fetched <= max_pages <= 20
