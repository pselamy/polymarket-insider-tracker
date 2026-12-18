"""Continuity of the logical source namespace across the official v1/v2 endpoint pair.

Contract item 4 (``specs/001-supported-trade-ingestion/spec.md``, 2026-10-18 amendment): the exact
official v1/v2 default endpoint pair with the same coverage mode keeps the existing v1 logical
source namespace, so a saved checkpoint and identity window survive the endpoint upgrade. Custom
URLs and coverage modes are never merged, and a corrupt checkpoint fails visibly rather than being
cleared or silently replaced.
"""

from __future__ import annotations

import hashlib
from contextlib import suppress

import pytest
from fakeredis import FakeAsyncRedis

from polymarket_insider_tracker.ingestor.observation_boundary import (
    BoundarySchemaError,
    ObservationBoundary,
    source_id,
)
from tests.fakes.redis_await import write_hash

OFFICIAL_V1 = "https://data-api.polymarket.com/trades"
OFFICIAL_V2 = "https://data-api.polymarket.com/v2/trades"
CUSTOM = "https://proxy.invalid/feed"
OTHER_CUSTOM = "https://other.invalid/trades"
HORIZON = 600
COVERAGES = ("all", "taker-only")


def _namespace(trades_url: str, coverage: str) -> str:
    return source_id(trades_url, coverage)


def _expected(trades_url: str, coverage: str) -> str:
    return hashlib.sha256(f"{trades_url}|{coverage}".encode()).hexdigest()[:12]


def _boundary(redis: FakeAsyncRedis, trades_url: str, coverage: str = "all") -> ObservationBoundary:
    return ObservationBoundary(
        redis, trades_url=trades_url, coverage=coverage, horizon_seconds=HORIZON
    )


@pytest.mark.parametrize("coverage", COVERAGES)
def test_official_v2_url_reuses_the_v1_namespace_for_each_coverage(coverage: str) -> None:
    # Arrange
    expected = _namespace(OFFICIAL_V1, coverage)
    # Act
    actual = _namespace(OFFICIAL_V2, coverage)
    # Assert
    assert actual == expected


@pytest.mark.parametrize("trades_url", [OFFICIAL_V1, OFFICIAL_V2])
def test_coverage_modes_stay_distinct_across_the_pair(trades_url: str) -> None:
    # Arrange
    all_namespace = _namespace(trades_url, "all")
    # Act
    taker_namespace = _namespace(trades_url, "taker-only")
    # Assert
    assert all_namespace != taker_namespace


@pytest.mark.parametrize("key_name", ["checkpoint_key", "identities_key", "loss_events_key"])
async def test_v1_and_v2_boundaries_share_every_durable_key(
    fake_redis: FakeAsyncRedis, key_name: str
) -> None:
    # Arrange
    v1 = _boundary(fake_redis, OFFICIAL_V1)
    # Act
    v2 = _boundary(fake_redis, OFFICIAL_V2)
    # Assert
    assert getattr(v1, key_name) == getattr(v2, key_name)


@pytest.mark.parametrize("coverage", COVERAGES)
def test_official_v1_namespace_is_byte_identical_to_before(coverage: str) -> None:
    # Arrange
    expected = _expected(OFFICIAL_V1, coverage)
    # Act
    actual = _namespace(OFFICIAL_V1, coverage)
    # Assert
    assert actual == expected


@pytest.mark.parametrize("coverage", COVERAGES)
def test_custom_namespace_is_byte_identical_to_before(coverage: str) -> None:
    # Arrange
    expected = _expected(CUSTOM, coverage)
    # Act
    actual = _namespace(CUSTOM, coverage)
    # Assert
    assert actual == expected


@pytest.mark.parametrize("official", [OFFICIAL_V1, OFFICIAL_V2])
def test_custom_url_is_not_merged_with_the_official_pair(official: str) -> None:
    # Arrange
    custom = _namespace(CUSTOM, "all")
    # Act
    official_namespace = _namespace(official, "all")
    # Assert
    assert custom != official_namespace


def test_distinct_custom_urls_are_not_merged() -> None:
    # Arrange
    custom = _namespace(CUSTOM, "all")
    # Act
    other = _namespace(OTHER_CUSTOM, "all")
    # Assert
    assert custom != other


@pytest.fixture
async def corrupt_boundary(fake_redis: FakeAsyncRedis) -> ObservationBoundary:
    key = f"polymarket:ingest:{_namespace(OFFICIAL_V1, 'all')}:checkpoint"
    await write_hash(fake_redis, key, {"schema_version": "999", "boundary_time": "1"})
    return _boundary(fake_redis, OFFICIAL_V2)


def test_corrupt_checkpoint_uses_the_shared_key(corrupt_boundary: ObservationBoundary) -> None:
    # Arrange
    key = f"polymarket:ingest:{_namespace(OFFICIAL_V1, 'all')}:checkpoint"
    # Act
    actual = corrupt_boundary.checkpoint_key
    # Assert
    assert actual == key


async def test_corrupt_checkpoint_on_the_shared_key_raises_and_is_never_cleared(
    corrupt_boundary: ObservationBoundary,
) -> None:
    # Arrange
    boundary = corrupt_boundary
    # Act / Assert
    with pytest.raises(BoundarySchemaError):
        await boundary.load()


async def test_corrupt_checkpoint_remains_after_failed_load(
    corrupt_boundary: ObservationBoundary, fake_redis: FakeAsyncRedis
) -> None:
    # Arrange
    with suppress(BoundarySchemaError):
        await corrupt_boundary.load()
    # Act
    exists = await fake_redis.exists(corrupt_boundary.checkpoint_key)
    # Assert
    assert exists == 1
