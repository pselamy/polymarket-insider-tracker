"""Direct contracts for page requests, pagination and acquisition errors."""

import pytest
from hypothesis import given
from hypothesis import strategies as st

from polymarket_insider_tracker.ingestor.v2_page import (
    V2EnvelopeError,
    V2Page,
    V2PageRequest,
    V2Pagination,
    V2PaginationError,
    V2TransientError,
    parse_v2_page,
)


@given(st.booleans(), st.integers(), st.integers())
def test_first_request_parameters(taker: bool, start: int, end: int) -> None:
    # Arrange
    request = V2PageRequest(taker_only=taker, start=start, end=end)
    # Act
    params = request.params()
    # Assert
    assert params == {
        "taker_only": "true" if taker else "false",
        "start": str(start),
        "end": str(end),
        "limit": "1000",
    }


@given(st.booleans(), st.integers(), st.integers(), st.text())
def test_continuation_parameters(taker: bool, start: int, end: int, cursor: str) -> None:
    # Arrange
    request = V2PageRequest(taker_only=taker, start=start, end=end, cursor=cursor)
    # Act
    params = request.params()
    # Assert
    assert params == {
        "taker_only": "true" if taker else "false",
        "start": str(start),
        "end": str(end),
        "cursor": cursor,
    }


@pytest.mark.parametrize(("cursor", "expected"), [(None, False), ("", True), ("next", True)])
def test_continuation_flag(cursor: str | None, expected: bool) -> None:
    # Arrange
    request = V2PageRequest(taker_only=False, start=0, end=1, cursor=cursor)
    # Act
    result = request.is_continuation
    # Assert
    assert result is expected


@given(st.lists(st.integers()), st.one_of(st.none(), st.text()), st.floats(allow_nan=False))
def test_page_preserves_envelope(rows: list[int], cursor: str | None, received: float) -> None:
    # Arrange
    request = V2PageRequest(taker_only=True, start=1, end=2)
    body = {"data": rows, "pagination": {"next_cursor": cursor, "has_more": cursor is not None}}
    # Act
    page = parse_v2_page(request, body, received_at=received)
    # Assert
    assert page == V2Page(request, tuple(rows), V2Pagination(cursor, cursor is not None), received)


@pytest.mark.parametrize("cursor", [1, False, [], {}])
def test_rejects_non_string_cursor(cursor: object) -> None:
    # Arrange
    request = V2PageRequest(taker_only=False, start=0, end=1)
    body: dict[str, object] = {"data": [], "pagination": {"next_cursor": cursor, "has_more": True}}
    # Act / Assert
    with pytest.raises(
        V2PaginationError, match="^malformed pagination: next_cursor is not a string or null$"
    ):
        parse_v2_page(request, body, received_at=1.0)


@pytest.mark.parametrize("has_more", [None, 0, 1, "true", []])
def test_rejects_non_boolean_has_more(has_more: object) -> None:
    # Arrange
    request = V2PageRequest(taker_only=False, start=0, end=1)
    body: dict[str, object] = {
        "data": [],
        "pagination": {"next_cursor": None, "has_more": has_more},
    }
    # Act / Assert
    with pytest.raises(
        V2PaginationError, match="^malformed pagination: has_more is not a boolean$"
    ):
        parse_v2_page(request, body, received_at=1.0)


@pytest.mark.parametrize(("cursor", "has_more"), [(None, True), ("next", False), ("", False)])
def test_rejects_contradictory_pagination(cursor: str | None, has_more: bool) -> None:
    # Arrange
    request = V2PageRequest(taker_only=False, start=0, end=1)
    body: dict[str, object] = {
        "data": [],
        "pagination": {"next_cursor": cursor, "has_more": has_more},
    }
    # Act / Assert
    with pytest.raises(
        V2PaginationError, match="^contradictory pagination: has_more disagrees with next_cursor$"
    ):
        parse_v2_page(request, body, received_at=1.0)


def test_missing_pagination_is_envelope_error() -> None:
    # Arrange
    request = V2PageRequest(taker_only=False, start=0, end=1)
    # Act / Assert
    with pytest.raises(V2EnvelopeError, match="pagination is not an object"):
        parse_v2_page(request, {"data": []}, received_at=1.0)


@pytest.mark.parametrize("delay", [0.0, 2.5, -1.0])
def test_transient_error_preserves_retry_delay(delay: float) -> None:
    # Arrange
    message = "temporary"
    # Act
    error = V2TransientError(message, retry_after_seconds=delay)
    # Assert
    assert error.retry_after_seconds == delay


def test_transient_error_preserves_message() -> None:
    # Arrange
    message = "temporary"
    # Act
    error = V2TransientError(message)
    # Assert
    assert str(error) == message


def test_transient_error_default_delay() -> None:
    # Arrange
    message = "temporary"
    # Act
    error = V2TransientError(message)
    # Assert
    assert error.retry_after_seconds == 0.0
