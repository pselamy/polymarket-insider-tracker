"""Generated invariants for boundary checkpoints and continuity proofs."""

from __future__ import annotations

import json

import pytest
from fakeredis import FakeAsyncRedis, FakeServer
from hypothesis import given
from hypothesis import strategies as st
from redis.exceptions import ConnectionError as RedisConnectionError

from polymarket_insider_tracker.endpoints import OFFICIAL_V1_TRADES_URL, OFFICIAL_V2_TRADES_URL
from polymarket_insider_tracker.ingestor.observation_boundary import (
    LOSS_EVENT_RETENTION,
    BoundaryOrigin,
    BoundarySchemaError,
    Checkpoint,
    LossEvent,
    LossReason,
    ObservationBoundary,
    ProofResult,
    source_id,
)
from tests.fakes import FakeClock
from tests.fakes.redis_await import settled


@given(
    boundary=st.integers(min_value=0, max_value=2**31),
    floor=st.integers(min_value=0, max_value=2**31),
    written=st.integers(min_value=0, max_value=2**31),
    last=st.integers(min_value=0, max_value=2**31),
    origin=st.sampled_from(list(BoundaryOrigin)),
    coverage=st.sampled_from(["all", "taker-only"]),
)
def test_checkpoint_mapping_round_trip(
    boundary: int, floor: int, written: int, last: int, origin: BoundaryOrigin, coverage: str
) -> None:
    # Arrange
    checkpoint = Checkpoint(boundary, floor, origin, written, coverage, last)
    mapping = {key.encode(): str(value).encode() for key, value in checkpoint.to_mapping().items()}

    # Act
    restored = Checkpoint.from_mapping(mapping)

    # Assert
    assert restored == checkpoint


@given(
    oldest=st.integers(min_value=0, max_value=2_000),
    target=st.integers(min_value=0, max_value=2_000),
    seen=st.sets(st.sampled_from(["a", "b", "c"])),
    ignored=st.sets(st.sampled_from(["a", "b", "c"])),
)
async def test_proof_uses_strict_reach_and_excludes_ignored_identities(
    oldest: int, target: int, seen: set[str], ignored: set[str]
) -> None:
    # Arrange
    redis = FakeAsyncRedis()
    boundary = ObservationBoundary(
        redis,
        trades_url="https://trades.invalid/trades",
        coverage="all",
        horizon_seconds=10_000,
        clock=FakeClock(2_000),
    )
    identities = {"a": 500, "b": 1_000, "c": 1_500}
    await boundary.advance(
        boundary_time=target,
        origin=BoundaryOrigin.PROVEN,
        last_request_end=target,
        identities=identities,
    )
    missing = tuple(
        k
        for k, timestamp in identities.items()
        if timestamp > oldest and k not in seen and k not in ignored
    )
    expected = ProofResult(target > oldest, not missing, oldest, missing)

    # Act
    proof = boundary.prove(page_identities=seen, oldest=oldest, ignored=ignored)

    # Assert
    assert proof == expected
    await redis.aclose()


async def test_proven_advance_preserves_first_start_emission_floor() -> None:
    # Arrange
    redis = FakeAsyncRedis()
    boundary = ObservationBoundary(
        redis,
        trades_url="https://trades.invalid/trades",
        coverage="all",
        horizon_seconds=600,
        clock=FakeClock(2000),
    )
    await boundary.advance(
        boundary_time=1000, origin=BoundaryOrigin.FIRST_START, last_request_end=1000, identities={}
    )

    # Act
    checkpoint = await boundary.advance(
        boundary_time=1500, origin=BoundaryOrigin.PROVEN, last_request_end=1500, identities={}
    )

    # Assert
    assert checkpoint.emission_floor == 1000
    await redis.aclose()


async def test_load_sets_the_in_memory_checkpoint() -> None:
    # Arrange
    redis = FakeAsyncRedis()
    writer = ObservationBoundary(
        redis,
        trades_url="https://trades.invalid/trades",
        coverage="all",
        horizon_seconds=600,
        clock=FakeClock(2000),
    )
    expected = await writer.advance(
        boundary_time=1000, origin=BoundaryOrigin.FIRST_START, last_request_end=1000, identities={}
    )
    reader = ObservationBoundary(
        redis,
        trades_url="https://trades.invalid/trades",
        coverage="all",
        horizon_seconds=600,
        clock=FakeClock(2000),
    )

    # Act
    await reader.load()

    # Assert
    assert reader.checkpoint == expected
    await redis.aclose()


def test_missing_fields_are_named_in_schema_error() -> None:
    # Arrange
    raw: dict[bytes, bytes] = {}
    # Act / Assert
    with pytest.raises(
        BoundarySchemaError, match=r"^checkpoint is missing schema_version, boundary_time,"
    ):
        Checkpoint.from_mapping(raw)


def test_non_object_loss_event_has_precise_error() -> None:
    # Arrange
    payload = b"[]"
    # Act / Assert
    with pytest.raises(ValueError, match="^loss event is not a JSON object$"):
        LossEvent.from_json(payload)


def test_loss_event_json_sorts_keys() -> None:
    # Arrange
    event = LossEvent(1, 2, LossReason.HORIZON_EXPIRED, 3, 4, 5)
    # Act
    payload = event.to_json()
    # Assert
    assert list(json.loads(payload)) == sorted(json.loads(payload))


def test_official_v2_uses_v1_namespace() -> None:
    # Arrange
    coverage = "all"
    # Act
    result = source_id(OFFICIAL_V2_TRADES_URL, coverage)
    # Assert
    assert result == source_id(OFFICIAL_V1_TRADES_URL, coverage)


def test_missing_boundary_has_precise_error() -> None:
    # Arrange
    boundary = ObservationBoundary(
        FakeAsyncRedis(), trades_url="https://trades.invalid", coverage="all", horizon_seconds=600
    )
    # Act / Assert
    with pytest.raises(
        BoundarySchemaError, match="^no boundary is loaded; anchor a first start before proving$"
    ):
        boundary.prove(page_identities=set(), oldest=1)


async def test_reload_caps_external_loss_events_at_retention() -> None:
    # Arrange
    redis = FakeAsyncRedis()
    boundary = ObservationBoundary(
        redis,
        trades_url="https://trades.invalid",
        coverage="all",
        horizon_seconds=600,
        clock=FakeClock(2000),
    )
    await boundary.advance(
        boundary_time=1000, origin=BoundaryOrigin.FIRST_START, last_request_end=1000, identities={}
    )
    event = LossEvent(1, 2, LossReason.HORIZON_EXPIRED, 3, 4, 5)
    await settled(
        redis.rpush(boundary.loss_events_key, *[event.to_json()] * (LOSS_EVENT_RETENTION + 2))
    )
    # Act
    await boundary.load()
    # Assert
    assert len(boundary.loss_events) == LOSS_EVENT_RETENTION
    await redis.aclose()


async def test_existing_loss_event_list_accepts_next_advance() -> None:
    # Arrange
    redis = FakeAsyncRedis()
    boundary = ObservationBoundary(
        redis,
        trades_url="https://trades.invalid",
        coverage="all",
        horizon_seconds=600,
        clock=FakeClock(2000),
    )
    event = LossEvent(1, 2, LossReason.HORIZON_EXPIRED, 3, 4, 5)
    await settled(redis.rpush(boundary.loss_events_key, event.to_json()))
    # Act
    result = await boundary.advance(
        boundary_time=1000, origin=BoundaryOrigin.FIRST_START, last_request_end=1000, identities={}
    )
    # Assert
    assert result.boundary_time == 1000
    await redis.aclose()


async def test_invalid_key_type_error_identifies_key() -> None:
    # Arrange
    redis = FakeAsyncRedis()
    boundary = ObservationBoundary(
        redis, trades_url="https://trades.invalid", coverage="all", horizon_seconds=600
    )
    await redis.set(boundary.identities_key, "wrong")
    # Act / Assert
    with pytest.raises(
        BoundarySchemaError,
        match=f"^boundary key {boundary.identities_key} has type string; expected zset$",
    ):
        await boundary.advance(
            boundary_time=1000,
            origin=BoundaryOrigin.FIRST_START,
            last_request_end=1000,
            identities={},
        )
    await redis.aclose()


@pytest.mark.parametrize("key_name", ["checkpoint_key", "identities_key", "loss_events_key"])
async def test_invalid_key_type_rejects_advance(key_name: str) -> None:
    # Arrange
    redis = FakeAsyncRedis()
    boundary = ObservationBoundary(
        redis, trades_url="https://trades.invalid", coverage="all", horizon_seconds=600
    )
    await redis.set(getattr(boundary, key_name), "wrong")
    # Act / Assert
    with pytest.raises(BoundarySchemaError, match="has type string"):
        await boundary.advance(
            boundary_time=1000,
            origin=BoundaryOrigin.FIRST_START,
            last_request_end=1000,
            identities={"new": 1000},
            loss_events=[LossEvent(1, 2, LossReason.HORIZON_EXPIRED, 3, 4, 5)],
        )
    await redis.aclose()


async def test_retain_requires_an_existing_checkpoint() -> None:
    # Arrange
    redis = FakeAsyncRedis()
    boundary = ObservationBoundary(
        redis, trades_url="https://trades.invalid", coverage="all", horizon_seconds=600
    )
    # Act / Assert
    with pytest.raises(BoundarySchemaError, match="expected hash"):
        await boundary.retain(identities={}, trim_floor=0, last_request_end=1)
    await redis.aclose()


async def test_retain_rejects_invalid_identity_key_type() -> None:
    # Arrange
    redis = FakeAsyncRedis()
    boundary = ObservationBoundary(
        redis, trades_url="https://trades.invalid", coverage="all", horizon_seconds=600
    )
    await boundary.advance(
        boundary_time=1000,
        origin=BoundaryOrigin.FIRST_START,
        last_request_end=1000,
        identities={"anchor": 1000},
    )
    await redis.delete(boundary.identities_key)
    await redis.set(boundary.identities_key, "wrong")
    # Act / Assert
    with pytest.raises(BoundarySchemaError, match="expected zset"):
        await boundary.retain(identities={"new": 1001}, trim_floor=400, last_request_end=1001)
    await redis.aclose()


@pytest.mark.parametrize("operation", ["advance", "record"])
async def test_disconnected_redis_rejects_writes(operation: str) -> None:
    # Arrange
    server = FakeServer()
    redis = FakeAsyncRedis(server=server)
    boundary = ObservationBoundary(
        redis, trades_url="https://trades.invalid", coverage="all", horizon_seconds=600
    )
    await boundary.advance(
        boundary_time=1000,
        origin=BoundaryOrigin.PROVEN,
        last_request_end=1000,
        identities={"kept": 1000},
    )
    server.connected = False
    # Act / Assert
    with pytest.raises(RedisConnectionError):
        if operation == "advance":
            await boundary.advance(
                boundary_time=2000,
                origin=BoundaryOrigin.PROVEN,
                last_request_end=2000,
                identities={"new": 2000},
            )
        else:
            await boundary.record_identity("new", 2000)
    server.connected = True
    await redis.aclose()


class BoundaryTypeProbe(ObservationBoundary):
    """Expose validation for malformed Redis type replies."""

    @staticmethod
    def validate_type_reply(actual: bytes) -> None:
        BoundaryTypeProbe._validate_key_type("key", actual, b"hash", False)


def test_invalid_key_type_bytes_are_rendered_with_replacement_character() -> None:
    # Arrange
    actual = b"\xff"
    # Act / Assert
    with pytest.raises(BoundarySchemaError, match="^boundary key key has type �; expected hash$"):
        BoundaryTypeProbe.validate_type_reply(actual)
