"""Corrupt durable boundary bytes are terminal schema errors."""

from typing import cast

import pytest
from fakeredis import FakeAsyncRedis
from hypothesis import given
from hypothesis import strategies as st

from polymarket_insider_tracker.ingestor.observation_boundary import (
    BoundarySchemaError,
    Checkpoint,
    ObservationBoundary,
)
from polymarket_insider_tracker.ingestor.trade_poller import IngestionState
from tests.fakes import FakeClock, FakeV2TradesServer, make_test_settings
from tests.fakes.redis_await import write_hash
from tests.ingestor._poller_harness import RecordingTradeCallback, build_poller

URL = "https://trades.invalid/trades"
FIELDS = {
    b"schema_version": b"2",
    b"boundary_time": b"1",
    b"emission_floor": b"1",
    b"boundary_origin": b"proven",
    b"written_at": b"1",
    b"coverage": b"all",
    b"last_request_end": b"1",
}


def test_invalid_checkpoint_key() -> None:
    # Arrange
    raw = {**FIELDS, b"secret\xff": b"1"}
    # Act / Assert
    with pytest.raises(BoundarySchemaError, match="^checkpoint contains non-UTF-8 bytes$"):
        Checkpoint.from_mapping(raw)


def test_invalid_checkpoint_value() -> None:
    # Arrange
    raw = {**FIELDS, b"boundary_time": b"secret\xff"}
    # Act / Assert
    with pytest.raises(BoundarySchemaError, match="^checkpoint contains non-UTF-8 bytes$"):
        Checkpoint.from_mapping(raw)


async def test_invalid_window_member(fake_redis: FakeAsyncRedis) -> None:
    # Arrange
    boundary = ObservationBoundary(
        fake_redis, trades_url=URL, coverage="all", horizon_seconds=600, clock=FakeClock(1)
    )
    await write_hash(
        fake_redis, boundary.checkpoint_key, {k.decode(): v.decode() for k, v in FIELDS.items()}
    )
    await fake_redis.zadd(boundary.identities_key, {b"secret\xff": 1})
    # Act / Assert
    with pytest.raises(BoundarySchemaError, match="^identity window contains non-UTF-8 bytes$"):
        await boundary.load()


@given(st.dictionaries(st.sampled_from(tuple(FIELDS)), st.binary()))
def test_arbitrary_checkpoint_values_are_decoded_or_rejected(values: dict[bytes, bytes]) -> None:
    # Arrange
    raw = {**FIELDS, **values}
    # Act
    try:
        result = Checkpoint.from_mapping(raw)
    except BoundarySchemaError:
        result = None
    # Assert
    assert result is None or isinstance(result, Checkpoint)


async def test_corrupt_checkpoint_fails_poller(fake_redis: FakeAsyncRedis) -> None:
    # Arrange
    clock = FakeClock(1)
    server = FakeV2TradesServer(clock=clock)
    poller = build_poller(
        server,
        clock,
        fake_redis,
        make_test_settings(trades_url=URL).polymarket,
        RecordingTradeCallback(),
    )
    raw = {k.decode(): v.decode() for k, v in FIELDS.items()}
    raw["boundary_time"] = cast(str, b"\xff")  # The byte-mode client accepts bytes.
    await write_hash(fake_redis, poller.boundary.checkpoint_key, raw)
    # Act
    await poller.run_cycle()
    # Assert
    assert poller.state is IngestionState.FAILED
