"""Observable boundaries of the cursor walker and its error diagnostics."""

import pytest

from polymarket_insider_tracker.ingestor.trade_row_v2 import parse_v2_trade_row
from polymarket_insider_tracker.ingestor.v2_cursor_walk import CursorWalk
from polymarket_insider_tracker.ingestor.v2_page import (
    V2EnvelopeError,
    V2PaginationError,
    V2TransientError,
)
from tests.fakes import FakeCursorFeed, v2_envelope
from tests.ingestor._v2_walk_harness import END, NOW, START, build_walk, run_walk, v2_rows


async def test_default_budget_permits_a_request() -> None:
    # Arrange
    feed = FakeCursorFeed({None: v2_envelope([])})
    walk = CursorWalk(feed)

    # Act
    result = await walk.run(taker_only=False, start=START, end=END)

    # Assert
    assert result.pages_fetched == 1


async def test_custom_retry_limit_is_respected() -> None:
    # Arrange
    feed = FakeCursorFeed({None: v2_envelope([])})
    feed.fail_next(V2TransientError("temporary"))
    harness = build_walk(feed, max_retries=0)

    # Act / Assert
    with pytest.raises(V2TransientError):
        await harness.walk.run(taker_only=False, start=START, end=END)


async def test_recorded_page_keeps_its_request() -> None:
    # Arrange
    feed = FakeCursorFeed({None: v2_envelope([])})

    # Act
    result, _ = await run_walk(feed)

    # Assert
    assert result.pages[0].request == feed.requests[0]


async def test_recorded_page_keeps_receive_time() -> None:
    # Arrange
    feed = FakeCursorFeed({None: v2_envelope([])})

    # Act
    result, _ = await run_walk(feed)

    # Assert
    assert result.pages[0].received_at == NOW


async def test_invalid_row_diagnostic_is_preserved() -> None:
    # Arrange
    row = v2_rows(1)[0]
    del row["transaction_hash"]
    feed = FakeCursorFeed({None: v2_envelope([row])})

    # Act
    result, _ = await run_walk(feed)

    # Assert
    assert result.invalid_rows == (parse_v2_trade_row(row, now=NOW),)


@pytest.mark.parametrize("limit", [0, 21])
def test_invalid_limit_diagnostic(limit: int) -> None:
    # Arrange
    feed = FakeCursorFeed({})

    # Act / Assert
    with pytest.raises(ValueError, match=r"^max_pages must be between 1 and 20$"):
        CursorWalk(feed, max_pages=limit)


async def test_repeated_cursor_diagnostic() -> None:
    # Arrange
    feed = FakeCursorFeed(
        {None: v2_envelope([], next_cursor="c"), "c": v2_envelope([], next_cursor="c")}
    )

    # Act / Assert
    with pytest.raises(
        V2PaginationError, match=r"^repeated cursor: the feed returned a cursor already followed$"
    ):
        await run_walk(feed)


async def test_oversized_page_diagnostic() -> None:
    # Arrange
    feed = FakeCursorFeed({None: v2_envelope(v2_rows(1001))})

    # Act / Assert
    with pytest.raises(V2EnvelopeError, match=r"^page exceeds the documented limit of 1000 rows$"):
        await run_walk(feed)
