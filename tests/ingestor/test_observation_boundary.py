"""Durable observation boundary: checkpoint, identity window, loss events, and the proof rule."""

from __future__ import annotations

import hashlib
import json
from contextlib import suppress
from typing import cast

import pytest
from fakeredis import FakeAsyncRedis, FakeServer
from redis.asyncio import Redis
from redis.exceptions import ConnectionError as RedisConnectionError

from polymarket_insider_tracker.ingestor.observation_boundary import (
    LOSS_EVENT_RETENTION,
    SCHEMA_VERSION,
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
from tests.fakes.redis_await import (
    ScoredSetReader,
    as_bytes,
    read_hash,
    read_list,
    scored_members,
    write_hash,
)

URL = "https://trades.invalid/trades"
NOW = 1_788_983_720
HORIZON = 600


def _boundary(
    redis: Redis, *, coverage: str = "all", clock: FakeClock | None = None
) -> ObservationBoundary:
    return ObservationBoundary(
        redis,
        trades_url=URL,
        coverage=coverage,
        horizon_seconds=HORIZON,
        clock=clock or FakeClock(NOW),
    )


async def _zset(redis: ScoredSetReader, key: str) -> dict[str, int]:
    return {member.decode(): int(score) for member, score in await scored_members(redis, key)}


def _event(from_time: int, reason: LossReason = LossReason.HORIZON_EXPIRED) -> LossEvent:
    return LossEvent(
        from_time=from_time,
        to_time=from_time + 100,
        reason=reason,
        detected_at=NOW,
        recorded_at=NOW + 5,
        pages_examined=2,
    )


class TestNamespace:
    def test_source_id_is_the_sha256_prefix_of_url_and_coverage(self) -> None:
        # Arrange
        # Act
        expected = hashlib.sha256(f"{URL}|all".encode()).hexdigest()[:12]

        # Assert
        assert source_id(URL, "all") == expected

    def test_source_id_is_the_sha256_prefix_of_url_and_coverage_check_2(self) -> None:
        # Arrange
        # Act
        expected = hashlib.sha256(f"{URL}|all".encode()).hexdigest()[:12]

        # Assert
        assert source_id(URL, "taker-only") != expected

    def test_source_id_is_the_sha256_prefix_of_url_and_coverage_check_3(self) -> None:
        # Arrange
        # Act
        expected = hashlib.sha256(f"{URL}|all".encode()).hexdigest()[:12]

        # Assert
        assert source_id("https://other.invalid/trades", "all") != expected

    async def test_keys_live_under_the_documented_prefix(self, fake_redis: FakeAsyncRedis) -> None:
        # Arrange
        boundary = _boundary(fake_redis)
        # Act
        prefix = f"polymarket:ingest:{source_id(URL, 'all')}:"

        # Assert
        assert boundary.checkpoint_key == f"{prefix}checkpoint"

    async def test_keys_live_under_the_documented_prefix_check_2(
        self, fake_redis: FakeAsyncRedis
    ) -> None:
        # Arrange
        boundary = _boundary(fake_redis)
        # Act
        prefix = f"polymarket:ingest:{source_id(URL, 'all')}:"

        # Assert
        assert boundary.identities_key == f"{prefix}identities"

    async def test_keys_live_under_the_documented_prefix_check_3(
        self, fake_redis: FakeAsyncRedis
    ) -> None:
        # Arrange
        boundary = _boundary(fake_redis)
        # Act
        prefix = f"polymarket:ingest:{source_id(URL, 'all')}:"

        # Assert
        assert boundary.loss_events_key == f"{prefix}loss-events"


class TestLoad:
    async def test_absent_checkpoint_loads_as_none_with_an_empty_window(
        self, fake_redis: FakeAsyncRedis
    ) -> None:
        # Arrange
        # Act
        boundary = _boundary(fake_redis)

        # Assert
        assert await boundary.load() is None

    async def test_absent_checkpoint_loads_as_none_with_an_empty_window_check_2(
        self, fake_redis: FakeAsyncRedis
    ) -> None:
        # Arrange
        boundary = _boundary(fake_redis)

        # Act
        await boundary.load()
        # Assert
        assert boundary.checkpoint is None

    async def test_absent_checkpoint_loads_as_none_with_an_empty_window_check_3(
        self, fake_redis: FakeAsyncRedis
    ) -> None:
        # Arrange
        boundary = _boundary(fake_redis)

        # Act
        await boundary.load()
        # Assert
        assert dict(boundary.window) == {}

    async def test_absent_checkpoint_loads_as_none_with_an_empty_window_check_4(
        self, fake_redis: FakeAsyncRedis
    ) -> None:
        # Arrange
        boundary = _boundary(fake_redis)

        # Act
        await boundary.load()
        # Assert
        assert boundary.loss_events == ()

    async def test_first_start_anchor_is_durable_and_reloads_the_window(
        self, fake_redis: FakeAsyncRedis
    ) -> None:
        # Arrange
        boundary = _boundary(fake_redis, clock=FakeClock(NOW + 7))

        # Act
        written = await boundary.advance(
            boundary_time=NOW,
            origin=BoundaryOrigin.FIRST_START,
            last_request_end=NOW + 1,
            identities={"a": NOW - 10, "b": NOW},
        )

        # Assert
        assert written == Checkpoint(
            boundary_time=NOW,
            emission_floor=NOW,
            boundary_origin=BoundaryOrigin.FIRST_START,
            written_at=NOW + 7,
            coverage="all",
            last_request_end=NOW + 1,
        )

    async def test_first_start_anchor_is_durable_and_reloads_the_window_check_2(
        self, fake_redis: FakeAsyncRedis
    ) -> None:
        # Arrange
        boundary = _boundary(fake_redis, clock=FakeClock(NOW + 7))

        # Act
        await boundary.advance(
            boundary_time=NOW,
            origin=BoundaryOrigin.FIRST_START,
            last_request_end=NOW + 1,
            identities={"a": NOW - 10, "b": NOW},
        )

        # Assert
        assert await read_hash(fake_redis, boundary.checkpoint_key) == {
            b"schema_version": str(SCHEMA_VERSION).encode(),
            b"boundary_time": str(NOW).encode(),
            b"emission_floor": str(NOW).encode(),
            b"boundary_origin": b"first-start",
            b"written_at": str(NOW + 7).encode(),
            b"coverage": b"all",
            b"last_request_end": str(NOW + 1).encode(),
        }

    async def test_first_start_anchor_is_durable_and_reloads_the_window_check_3(
        self, fake_redis: FakeAsyncRedis
    ) -> None:
        # Arrange
        boundary = _boundary(fake_redis, clock=FakeClock(NOW + 7))

        written = await boundary.advance(
            boundary_time=NOW,
            origin=BoundaryOrigin.FIRST_START,
            last_request_end=NOW + 1,
            identities={"a": NOW - 10, "b": NOW},
        )

        # Act
        reloaded = _boundary(fake_redis)
        # Assert
        assert await reloaded.load() == written

    async def test_first_start_anchor_is_durable_and_reloads_the_window_check_4(
        self, fake_redis: FakeAsyncRedis
    ) -> None:
        # Arrange
        boundary = _boundary(fake_redis, clock=FakeClock(NOW + 7))

        await boundary.advance(
            boundary_time=NOW,
            origin=BoundaryOrigin.FIRST_START,
            last_request_end=NOW + 1,
            identities={"a": NOW - 10, "b": NOW},
        )

        reloaded = _boundary(fake_redis)
        # Act
        await reloaded.load()
        # Assert
        assert dict(reloaded.window) == {"a": NOW - 10, "b": NOW}

    async def test_first_start_anchor_is_durable_and_reloads_the_window_check_5(
        self, fake_redis: FakeAsyncRedis
    ) -> None:
        # Arrange
        boundary = _boundary(fake_redis, clock=FakeClock(NOW + 7))

        await boundary.advance(
            boundary_time=NOW,
            origin=BoundaryOrigin.FIRST_START,
            last_request_end=NOW + 1,
            identities={"a": NOW - 10, "b": NOW},
        )

        reloaded = _boundary(fake_redis)
        # Act
        await reloaded.load()
        # Assert
        assert reloaded.contains("a") is True

    async def test_first_start_anchor_is_durable_and_reloads_the_window_check_6(
        self, fake_redis: FakeAsyncRedis
    ) -> None:
        # Arrange
        boundary = _boundary(fake_redis, clock=FakeClock(NOW + 7))

        await boundary.advance(
            boundary_time=NOW,
            origin=BoundaryOrigin.FIRST_START,
            last_request_end=NOW + 1,
            identities={"a": NOW - 10, "b": NOW},
        )

        reloaded = _boundary(fake_redis)
        # Act
        await reloaded.load()
        # Assert
        assert reloaded.contains("zzz") is False

    async def test_first_start_anchor_is_durable_and_reloads_the_window_check_7(
        self, fake_redis: FakeAsyncRedis
    ) -> None:
        # Arrange
        boundary = _boundary(fake_redis, clock=FakeClock(NOW + 7))

        await boundary.advance(
            boundary_time=NOW,
            origin=BoundaryOrigin.FIRST_START,
            last_request_end=NOW + 1,
            identities={"a": NOW - 10, "b": NOW},
        )

        reloaded = _boundary(fake_redis)
        # Act
        await reloaded.load()
        # Assert
        assert dict(reloaded.window) == await _zset(fake_redis, boundary.identities_key)

    async def test_coverage_mismatch_is_treated_as_absent(self, fake_redis: FakeAsyncRedis) -> None:
        # Arrange
        boundary = _boundary(fake_redis)
        await write_hash(
            fake_redis,
            boundary.checkpoint_key,
            {
                "schema_version": str(SCHEMA_VERSION),
                "boundary_time": str(NOW),
                "emission_floor": str(NOW),
                "boundary_origin": "proven",
                "written_at": str(NOW),
                "coverage": "taker-only",
                "last_request_end": str(NOW),
            },
        )
        # Act
        await fake_redis.zadd(boundary.identities_key, {"stale": NOW})

        # Assert
        assert await boundary.load() is None

    async def test_coverage_mismatch_is_treated_as_absent_check_2(
        self, fake_redis: FakeAsyncRedis
    ) -> None:
        # Arrange
        boundary = _boundary(fake_redis)
        await write_hash(
            fake_redis,
            boundary.checkpoint_key,
            {
                "schema_version": str(SCHEMA_VERSION),
                "boundary_time": str(NOW),
                "emission_floor": str(NOW),
                "boundary_origin": "proven",
                "written_at": str(NOW),
                "coverage": "taker-only",
                "last_request_end": str(NOW),
            },
        )
        await fake_redis.zadd(boundary.identities_key, {"stale": NOW})

        # Act
        await boundary.load()
        # Assert
        assert dict(boundary.window) == {}

    @pytest.mark.parametrize(
        "mapping",
        [
            {"schema_version": str(2), "boundary_time": str(NOW), "coverage": "all"},
            {"schema_version": "one", "boundary_time": str(NOW), "coverage": "all"},
            {"boundary_time": str(NOW), "coverage": "all"},
            {"schema_version": str(1), "coverage": "all"},
            {
                "schema_version": str(1),
                "boundary_time": str(NOW),
                "boundary_origin": "unexpected",
                "written_at": str(NOW),
                "coverage": "all",
                "last_request_end": str(NOW),
            },
        ],
    )
    async def test_unknown_or_incomplete_schema_is_terminal(
        self, fake_redis: FakeAsyncRedis, mapping: dict[str, str]
    ) -> None:
        # Arrange
        boundary = _boundary(fake_redis)
        await write_hash(fake_redis, boundary.checkpoint_key, mapping)

        # Act / Assert
        with pytest.raises(BoundarySchemaError):
            await boundary.load()

    async def test_loss_events_reload_newest_first(self, fake_redis: FakeAsyncRedis) -> None:
        # Arrange
        boundary = _boundary(fake_redis)
        await boundary.advance(
            boundary_time=NOW,
            origin=BoundaryOrigin.RE_ANCHORED,
            last_request_end=NOW,
            identities={},
            loss_events=[_event(1), _event(2)],
        )

        reloaded = _boundary(fake_redis)
        # Act
        await reloaded.load()

        # Assert
        assert reloaded.loss_events == (_event(2), _event(1))

    async def test_loss_events_reload_newest_first_check_2(
        self, fake_redis: FakeAsyncRedis
    ) -> None:
        # Arrange
        boundary = _boundary(fake_redis)
        await boundary.advance(
            boundary_time=NOW,
            origin=BoundaryOrigin.RE_ANCHORED,
            last_request_end=NOW,
            identities={},
            loss_events=[_event(1), _event(2)],
        )

        reloaded = _boundary(fake_redis)
        # Act
        await reloaded.load()

        # Assert
        assert boundary.loss_events == (_event(2), _event(1))

    async def test_loss_events_reload_newest_first_check_3(
        self, fake_redis: FakeAsyncRedis
    ) -> None:
        # Arrange
        boundary = _boundary(fake_redis)
        await boundary.advance(
            boundary_time=NOW,
            origin=BoundaryOrigin.RE_ANCHORED,
            last_request_end=NOW,
            identities={},
            loss_events=[_event(1), _event(2)],
        )

        reloaded = _boundary(fake_redis)
        # Act
        await reloaded.load()

        # Assert
        assert json.loads(_event(1).to_json()) == {
            "from_time": 1,
            "to_time": 101,
            "reason": "horizon-expired",
            "detected_at": NOW,
            "recorded_at": NOW + 5,
            "pages_examined": 2,
        }


class TestProof:
    async def test_reach_and_continuity_prove_a_page(self, fake_redis: FakeAsyncRedis) -> None:
        # Arrange
        boundary = _boundary(fake_redis)
        await boundary.advance(
            boundary_time=1_000,
            origin=BoundaryOrigin.PROVEN,
            last_request_end=1_000,
            identities={"old": 700, "mid": 900, "newest": 1_000},
        )

        proven = boundary.prove(page_identities={"mid", "newest", "later"}, oldest=800)
        boundary.prove(page_identities={"mid", "newest"}, oldest=1_000)
        boundary.prove(page_identities={"newest", "later"}, oldest=800)
        # Act
        boundary.prove(page_identities=set(), oldest=None)

        # Assert
        assert proven == ProofResult(reach=True, continuity=True, oldest=800)

    async def test_reach_and_continuity_prove_a_page_check_2(
        self, fake_redis: FakeAsyncRedis
    ) -> None:
        # Arrange
        boundary = _boundary(fake_redis)
        await boundary.advance(
            boundary_time=1_000,
            origin=BoundaryOrigin.PROVEN,
            last_request_end=1_000,
            identities={"old": 700, "mid": 900, "newest": 1_000},
        )

        proven = boundary.prove(page_identities={"mid", "newest", "later"}, oldest=800)
        boundary.prove(page_identities={"mid", "newest"}, oldest=1_000)
        boundary.prove(page_identities={"newest", "later"}, oldest=800)
        # Act
        boundary.prove(page_identities=set(), oldest=None)

        # Assert
        assert proven.proven is True

    async def test_reach_and_continuity_prove_a_page_check_3(
        self, fake_redis: FakeAsyncRedis
    ) -> None:
        # Arrange
        boundary = _boundary(fake_redis)
        await boundary.advance(
            boundary_time=1_000,
            origin=BoundaryOrigin.PROVEN,
            last_request_end=1_000,
            identities={"old": 700, "mid": 900, "newest": 1_000},
        )

        boundary.prove(page_identities={"mid", "newest", "later"}, oldest=800)
        no_reach = boundary.prove(page_identities={"mid", "newest"}, oldest=1_000)
        boundary.prove(page_identities={"newest", "later"}, oldest=800)
        # Act
        boundary.prove(page_identities=set(), oldest=None)

        # Assert
        assert no_reach == ProofResult(reach=False, continuity=True, oldest=1_000)

    async def test_reach_and_continuity_prove_a_page_check_4(
        self, fake_redis: FakeAsyncRedis
    ) -> None:
        # Arrange
        boundary = _boundary(fake_redis)
        await boundary.advance(
            boundary_time=1_000,
            origin=BoundaryOrigin.PROVEN,
            last_request_end=1_000,
            identities={"old": 700, "mid": 900, "newest": 1_000},
        )

        boundary.prove(page_identities={"mid", "newest", "later"}, oldest=800)
        boundary.prove(page_identities={"mid", "newest"}, oldest=1_000)
        no_continuity = boundary.prove(page_identities={"newest", "later"}, oldest=800)
        # Act
        boundary.prove(page_identities=set(), oldest=None)

        # Assert
        assert no_continuity == ProofResult(
            reach=True, continuity=False, oldest=800, missing_identities=("mid",)
        )

    async def test_reach_and_continuity_prove_a_page_check_5(
        self, fake_redis: FakeAsyncRedis
    ) -> None:
        # Arrange
        boundary = _boundary(fake_redis)
        await boundary.advance(
            boundary_time=1_000,
            origin=BoundaryOrigin.PROVEN,
            last_request_end=1_000,
            identities={"old": 700, "mid": 900, "newest": 1_000},
        )

        boundary.prove(page_identities={"mid", "newest", "later"}, oldest=800)
        boundary.prove(page_identities={"mid", "newest"}, oldest=1_000)
        no_continuity = boundary.prove(page_identities={"newest", "later"}, oldest=800)
        # Act
        boundary.prove(page_identities=set(), oldest=None)

        # Assert
        assert no_continuity.missing == 1

    async def test_reach_and_continuity_prove_a_page_check_6(
        self, fake_redis: FakeAsyncRedis
    ) -> None:
        # Arrange
        boundary = _boundary(fake_redis)
        await boundary.advance(
            boundary_time=1_000,
            origin=BoundaryOrigin.PROVEN,
            last_request_end=1_000,
            identities={"old": 700, "mid": 900, "newest": 1_000},
        )

        boundary.prove(page_identities={"mid", "newest", "later"}, oldest=800)
        boundary.prove(page_identities={"mid", "newest"}, oldest=1_000)
        boundary.prove(page_identities={"newest", "later"}, oldest=800)
        # Act
        empty = boundary.prove(page_identities=set(), oldest=None)

        # Assert
        assert empty == ProofResult(reach=False, continuity=True, oldest=None)

    async def test_reach_and_continuity_prove_a_page_check_7(
        self, fake_redis: FakeAsyncRedis
    ) -> None:
        # Arrange
        boundary = _boundary(fake_redis)
        await boundary.advance(
            boundary_time=1_000,
            origin=BoundaryOrigin.PROVEN,
            last_request_end=1_000,
            identities={"old": 700, "mid": 900, "newest": 1_000},
        )

        boundary.prove(page_identities={"mid", "newest", "later"}, oldest=800)
        boundary.prove(page_identities={"mid", "newest"}, oldest=1_000)
        boundary.prove(page_identities={"newest", "later"}, oldest=800)
        # Act
        empty = boundary.prove(page_identities=set(), oldest=None)

        # Assert
        assert empty.proven is False

    async def test_equal_second_rows_at_the_oldest_timestamp_are_not_expected(
        self, fake_redis: FakeAsyncRedis
    ) -> None:
        # Arrange
        boundary = _boundary(fake_redis)
        await boundary.advance(
            boundary_time=1_000,
            origin=BoundaryOrigin.PROVEN,
            last_request_end=1_000,
            identities={"same-second-a": 800, "same-second-b": 800, "newer": 900},
        )

        # Act
        proof = boundary.prove(page_identities={"same-second-b", "newer"}, oldest=800)

        # Assert
        assert proof.proven is True

    async def test_proof_against_an_explicit_provisional_boundary(
        self, fake_redis: FakeAsyncRedis
    ) -> None:
        # Arrange
        boundary = _boundary(fake_redis)
        await boundary.advance(
            boundary_time=1_000,
            origin=BoundaryOrigin.PROVEN,
            last_request_end=1_000,
            identities={"newest": 1_000},
        )
        await boundary.record_identity("provisional", 1_200)

        against_durable = boundary.prove(page_identities={"provisional"}, oldest=1_100)
        # Act
        boundary.prove(page_identities={"provisional"}, oldest=1_100, boundary_time=1_200)

        # Assert
        assert against_durable.reach is False

    async def test_proof_against_an_explicit_provisional_boundary_check_2(
        self, fake_redis: FakeAsyncRedis
    ) -> None:
        # Arrange
        boundary = _boundary(fake_redis)
        await boundary.advance(
            boundary_time=1_000,
            origin=BoundaryOrigin.PROVEN,
            last_request_end=1_000,
            identities={"newest": 1_000},
        )
        await boundary.record_identity("provisional", 1_200)

        boundary.prove(page_identities={"provisional"}, oldest=1_100)
        # Act
        against_provisional = boundary.prove(
            page_identities={"provisional"}, oldest=1_100, boundary_time=1_200
        )

        # Assert
        assert against_provisional == ProofResult(reach=True, continuity=True, oldest=1_100)

    async def test_ignored_identities_do_not_break_continuity(
        self, fake_redis: FakeAsyncRedis
    ) -> None:
        # Arrange
        boundary = _boundary(fake_redis)
        await boundary.advance(
            boundary_time=1_000,
            origin=BoundaryOrigin.PROVEN,
            last_request_end=1_000,
            identities={"gone": 900, "present": 950},
        )

        strict = boundary.prove(page_identities={"present"}, oldest=800)
        # Act
        boundary.prove(page_identities={"present"}, oldest=800, ignored={"gone"})

        # Assert
        assert strict.missing_identities == ("gone",)

    async def test_ignored_identities_do_not_break_continuity_check_2(
        self, fake_redis: FakeAsyncRedis
    ) -> None:
        # Arrange
        boundary = _boundary(fake_redis)
        await boundary.advance(
            boundary_time=1_000,
            origin=BoundaryOrigin.PROVEN,
            last_request_end=1_000,
            identities={"gone": 900, "present": 950},
        )

        boundary.prove(page_identities={"present"}, oldest=800)
        # Act
        lenient = boundary.prove(page_identities={"present"}, oldest=800, ignored={"gone"})

        # Assert
        assert lenient.proven is True

    async def test_prove_requires_a_boundary(self, fake_redis: FakeAsyncRedis) -> None:
        # Arrange
        boundary = _boundary(fake_redis)

        # Act / Assert
        with pytest.raises(BoundarySchemaError, match="no boundary"):
            boundary.prove(page_identities=set(), oldest=1)


class TestWrites:
    async def test_record_identity_is_written_immediately(self, fake_redis: FakeAsyncRedis) -> None:
        # Arrange
        boundary = _boundary(fake_redis)

        # Act
        await boundary.record_identity("one", NOW)

        # Assert
        assert dict(boundary.window) == {"one": NOW}

    async def test_record_identity_is_written_immediately_check_2(
        self, fake_redis: FakeAsyncRedis
    ) -> None:
        # Arrange
        boundary = _boundary(fake_redis)

        # Act
        await boundary.record_identity("one", NOW)

        # Assert
        assert await _zset(fake_redis, boundary.identities_key) == {"one": NOW}

    async def test_advance_trims_relative_to_the_new_boundary(
        self, fake_redis: FakeAsyncRedis
    ) -> None:
        # Arrange
        boundary = _boundary(fake_redis)
        await boundary.advance(
            boundary_time=1_000,
            origin=BoundaryOrigin.PROVEN,
            last_request_end=1_000,
            identities={"drop": 300, "edge": 400, "keep": 900},
        )

        # Act
        await boundary.advance(
            boundary_time=1_000,
            origin=BoundaryOrigin.PROVEN,
            last_request_end=1_001,
            identities={"new": 1_000},
        )

        # Assert
        assert dict(boundary.window) == {"edge": 400, "keep": 900, "new": 1_000}

    async def test_advance_trims_relative_to_the_new_boundary_check_2(
        self, fake_redis: FakeAsyncRedis
    ) -> None:
        # Arrange
        boundary = _boundary(fake_redis)
        await boundary.advance(
            boundary_time=1_000,
            origin=BoundaryOrigin.PROVEN,
            last_request_end=1_000,
            identities={"drop": 300, "edge": 400, "keep": 900},
        )

        # Act
        await boundary.advance(
            boundary_time=1_000,
            origin=BoundaryOrigin.PROVEN,
            last_request_end=1_001,
            identities={"new": 1_000},
        )

        # Assert
        assert dict(boundary.window) == await _zset(fake_redis, boundary.identities_key)

    async def test_advance_trims_relative_to_the_new_boundary_check_3(
        self, fake_redis: FakeAsyncRedis
    ) -> None:
        # Arrange
        boundary = _boundary(fake_redis)
        await boundary.advance(
            boundary_time=1_000,
            origin=BoundaryOrigin.PROVEN,
            last_request_end=1_000,
            identities={"drop": 300, "edge": 400, "keep": 900},
        )

        # Act
        await boundary.advance(
            boundary_time=1_000,
            origin=BoundaryOrigin.PROVEN,
            last_request_end=1_001,
            identities={"new": 1_000},
        )

        # Assert
        assert boundary.checkpoint is not None

    async def test_advance_trims_relative_to_the_new_boundary_check_4(
        self, fake_redis: FakeAsyncRedis
    ) -> None:
        # Arrange
        boundary = _boundary(fake_redis)
        await boundary.advance(
            boundary_time=1_000,
            origin=BoundaryOrigin.PROVEN,
            last_request_end=1_000,
            identities={"drop": 300, "edge": 400, "keep": 900},
        )

        # Act
        await boundary.advance(
            boundary_time=1_000,
            origin=BoundaryOrigin.PROVEN,
            last_request_end=1_001,
            identities={"new": 1_000},
        )

        # Assert
        assert cast(Checkpoint, boundary.checkpoint).last_request_end == 1_001

    async def test_advance_trims_relative_to_the_new_boundary_check_5(
        self, fake_redis: FakeAsyncRedis
    ) -> None:
        # Arrange
        boundary = _boundary(fake_redis)
        await boundary.advance(
            boundary_time=1_000,
            origin=BoundaryOrigin.PROVEN,
            last_request_end=1_000,
            identities={"drop": 300, "edge": 400, "keep": 900},
        )

        # Act
        await boundary.advance(
            boundary_time=1_000,
            origin=BoundaryOrigin.PROVEN,
            last_request_end=1_001,
            identities={"new": 1_000},
        )

        # Assert
        assert cast(Checkpoint, boundary.checkpoint).emission_floor == 1_000

    async def test_reanchor_replaces_the_emission_floor(self, fake_redis: FakeAsyncRedis) -> None:
        # Arrange
        boundary = _boundary(fake_redis)
        await boundary.advance(
            boundary_time=1_000,
            origin=BoundaryOrigin.FIRST_START,
            last_request_end=1_000,
            identities={"anchor": 1_000},
        )

        # Act
        checkpoint = await boundary.advance(
            boundary_time=2_000,
            origin=BoundaryOrigin.RE_ANCHORED,
            last_request_end=2_000,
            identities={"new-anchor": 2_000},
        )

        # Assert
        assert checkpoint.emission_floor == 2_000

    @pytest.mark.parametrize(
        ("key_name", "value"),
        [("checkpoint_key", "bad"), ("identities_key", "bad"), ("loss_events_key", "bad")],
    )
    async def test_wrong_key_type_rejects_advance_without_partial_writes(
        self, fake_redis: FakeAsyncRedis, key_name: str, value: str
    ) -> None:
        # Arrange
        boundary = _boundary(fake_redis)
        key = getattr(boundary, key_name)
        await fake_redis.set(key, value)

        # Act
        with suppress(BoundarySchemaError):
            await boundary.advance(
                boundary_time=1_000,
                origin=BoundaryOrigin.FIRST_START,
                last_request_end=1_000,
                identities={"new": 1_000},
                loss_events=[_event(1)],
            )

        # Assert
        assert boundary.checkpoint is None

    @pytest.mark.parametrize(
        ("key_name", "value"),
        [("checkpoint_key", "bad"), ("identities_key", "bad"), ("loss_events_key", "bad")],
    )
    async def test_wrong_key_type_rejects_advance_without_partial_writes_check_2(
        self, fake_redis: FakeAsyncRedis, key_name: str, value: str
    ) -> None:
        # Arrange
        boundary = _boundary(fake_redis)
        key = getattr(boundary, key_name)
        await fake_redis.set(key, value)

        # Act
        with suppress(BoundarySchemaError):
            await boundary.advance(
                boundary_time=1_000,
                origin=BoundaryOrigin.FIRST_START,
                last_request_end=1_000,
                identities={"new": 1_000},
                loss_events=[_event(1)],
            )

        # Assert
        assert await fake_redis.exists(boundary.checkpoint_key) == (
            1 if key_name == "checkpoint_key" else 0
        )

    async def test_retain_writes_identities_without_moving_the_boundary(
        self, fake_redis: FakeAsyncRedis
    ) -> None:
        # Arrange
        boundary = _boundary(fake_redis)
        await boundary.advance(
            boundary_time=1_000,
            origin=BoundaryOrigin.PROVEN,
            last_request_end=1_000,
            identities={"anchor": 1_000},
        )

        # Act
        await boundary.retain(
            identities={"gap-side": 1_500, "stale": 700},
            trim_floor=800,
            last_request_end=1_500,
        )

        # Assert
        assert boundary.checkpoint is not None

    async def test_retain_writes_identities_without_moving_the_boundary_check_2(
        self, fake_redis: FakeAsyncRedis
    ) -> None:
        # Arrange
        boundary = _boundary(fake_redis)
        await boundary.advance(
            boundary_time=1_000,
            origin=BoundaryOrigin.PROVEN,
            last_request_end=1_000,
            identities={"anchor": 1_000},
        )

        # Act
        await boundary.retain(
            identities={"gap-side": 1_500, "stale": 700},
            trim_floor=800,
            last_request_end=1_500,
        )

        # Assert
        assert cast(Checkpoint, boundary.checkpoint).boundary_time == 1_000

    async def test_retain_writes_identities_without_moving_the_boundary_check_3(
        self, fake_redis: FakeAsyncRedis
    ) -> None:
        # Arrange
        boundary = _boundary(fake_redis)
        await boundary.advance(
            boundary_time=1_000,
            origin=BoundaryOrigin.PROVEN,
            last_request_end=1_000,
            identities={"anchor": 1_000},
        )

        # Act
        await boundary.retain(
            identities={"gap-side": 1_500, "stale": 700},
            trim_floor=800,
            last_request_end=1_500,
        )

        # Assert
        assert cast(Checkpoint, boundary.checkpoint).boundary_origin is BoundaryOrigin.PROVEN

    async def test_retain_writes_identities_without_moving_the_boundary_check_4(
        self, fake_redis: FakeAsyncRedis
    ) -> None:
        # Arrange
        boundary = _boundary(fake_redis)
        await boundary.advance(
            boundary_time=1_000,
            origin=BoundaryOrigin.PROVEN,
            last_request_end=1_000,
            identities={"anchor": 1_000},
        )

        # Act
        await boundary.retain(
            identities={"gap-side": 1_500, "stale": 700},
            trim_floor=800,
            last_request_end=1_500,
        )

        # Assert
        assert cast(Checkpoint, boundary.checkpoint).last_request_end == 1_500

    async def test_retain_writes_identities_without_moving_the_boundary_check_5(
        self, fake_redis: FakeAsyncRedis
    ) -> None:
        # Arrange
        boundary = _boundary(fake_redis)
        await boundary.advance(
            boundary_time=1_000,
            origin=BoundaryOrigin.PROVEN,
            last_request_end=1_000,
            identities={"anchor": 1_000},
        )

        # Act
        await boundary.retain(
            identities={"gap-side": 1_500, "stale": 700},
            trim_floor=800,
            last_request_end=1_500,
        )

        # Assert
        assert await as_bytes(fake_redis.hget(boundary.checkpoint_key, "boundary_time")) == b"1000"

    async def test_retain_writes_identities_without_moving_the_boundary_check_6(
        self, fake_redis: FakeAsyncRedis
    ) -> None:
        # Arrange
        boundary = _boundary(fake_redis)
        await boundary.advance(
            boundary_time=1_000,
            origin=BoundaryOrigin.PROVEN,
            last_request_end=1_000,
            identities={"anchor": 1_000},
        )

        # Act
        await boundary.retain(
            identities={"gap-side": 1_500, "stale": 700},
            trim_floor=800,
            last_request_end=1_500,
        )

        # Assert
        assert (
            await as_bytes(fake_redis.hget(boundary.checkpoint_key, "last_request_end")) == b"1500"
        )

    async def test_retain_writes_identities_without_moving_the_boundary_check_7(
        self, fake_redis: FakeAsyncRedis
    ) -> None:
        # Arrange
        boundary = _boundary(fake_redis)
        await boundary.advance(
            boundary_time=1_000,
            origin=BoundaryOrigin.PROVEN,
            last_request_end=1_000,
            identities={"anchor": 1_000},
        )

        # Act
        await boundary.retain(
            identities={"gap-side": 1_500, "stale": 700},
            trim_floor=800,
            last_request_end=1_500,
        )

        # Assert
        assert dict(boundary.window) == {"anchor": 1_000, "gap-side": 1_500}

    async def test_retain_writes_identities_without_moving_the_boundary_check_8(
        self, fake_redis: FakeAsyncRedis
    ) -> None:
        # Arrange
        boundary = _boundary(fake_redis)
        await boundary.advance(
            boundary_time=1_000,
            origin=BoundaryOrigin.PROVEN,
            last_request_end=1_000,
            identities={"anchor": 1_000},
        )

        # Act
        await boundary.retain(
            identities={"gap-side": 1_500, "stale": 700},
            trim_floor=800,
            last_request_end=1_500,
        )

        # Assert
        assert dict(boundary.window) == await _zset(fake_redis, boundary.identities_key)

    async def test_retain_requires_a_checkpoint_and_valid_key_types(
        self, fake_redis: FakeAsyncRedis
    ) -> None:
        # Arrange
        boundary = _boundary(fake_redis)
        with suppress(BoundarySchemaError):
            await boundary.retain(identities={}, trim_floor=0, last_request_end=1)

        await boundary.advance(
            boundary_time=1_000,
            origin=BoundaryOrigin.FIRST_START,
            last_request_end=1_000,
            identities={"anchor": 1_000},
        )
        await fake_redis.delete(boundary.identities_key)
        await fake_redis.set(boundary.identities_key, "wrong-type")

        # Act
        with suppress(BoundarySchemaError):
            await boundary.retain(identities={"new": 1_001}, trim_floor=400, last_request_end=1_001)

        # Assert
        assert boundary.checkpoint is not None

    async def test_retain_requires_a_checkpoint_and_valid_key_types_check_2(
        self, fake_redis: FakeAsyncRedis
    ) -> None:
        # Arrange
        boundary = _boundary(fake_redis)
        with suppress(BoundarySchemaError):
            await boundary.retain(identities={}, trim_floor=0, last_request_end=1)

        await boundary.advance(
            boundary_time=1_000,
            origin=BoundaryOrigin.FIRST_START,
            last_request_end=1_000,
            identities={"anchor": 1_000},
        )
        await fake_redis.delete(boundary.identities_key)
        await fake_redis.set(boundary.identities_key, "wrong-type")

        # Act
        with suppress(BoundarySchemaError):
            await boundary.retain(identities={"new": 1_001}, trim_floor=400, last_request_end=1_001)

        # Assert
        assert cast(Checkpoint, boundary.checkpoint).last_request_end == 1_000

    async def test_loss_events_are_capped_newest_first(self, fake_redis: FakeAsyncRedis) -> None:
        # Arrange
        boundary = _boundary(fake_redis)

        await boundary.advance(
            boundary_time=NOW,
            origin=BoundaryOrigin.RE_ANCHORED,
            last_request_end=NOW,
            identities={},
            loss_events=[_event(n) for n in range(LOSS_EVENT_RETENTION + 10)],
        )

        # Act
        stored = await read_list(fake_redis, boundary.loss_events_key)
        # Assert
        assert len(stored) == LOSS_EVENT_RETENTION

    async def test_loss_events_are_capped_newest_first_check_2(
        self, fake_redis: FakeAsyncRedis
    ) -> None:
        # Arrange
        boundary = _boundary(fake_redis)

        await boundary.advance(
            boundary_time=NOW,
            origin=BoundaryOrigin.RE_ANCHORED,
            last_request_end=NOW,
            identities={},
            loss_events=[_event(n) for n in range(LOSS_EVENT_RETENTION + 10)],
        )

        # Act
        stored = await read_list(fake_redis, boundary.loss_events_key)
        # Assert
        assert LossEvent.from_json(stored[0]).from_time == LOSS_EVENT_RETENTION + 9

    async def test_loss_events_are_capped_newest_first_check_3(
        self, fake_redis: FakeAsyncRedis
    ) -> None:
        # Arrange
        boundary = _boundary(fake_redis)

        await boundary.advance(
            boundary_time=NOW,
            origin=BoundaryOrigin.RE_ANCHORED,
            last_request_end=NOW,
            identities={},
            loss_events=[_event(n) for n in range(LOSS_EVENT_RETENTION + 10)],
        )

        # Act
        await read_list(fake_redis, boundary.loss_events_key)
        # Assert
        assert len(boundary.loss_events) == LOSS_EVENT_RETENTION

    async def test_loss_events_are_capped_newest_first_check_4(
        self, fake_redis: FakeAsyncRedis
    ) -> None:
        # Arrange
        boundary = _boundary(fake_redis)

        await boundary.advance(
            boundary_time=NOW,
            origin=BoundaryOrigin.RE_ANCHORED,
            last_request_end=NOW,
            identities={},
            loss_events=[_event(n) for n in range(LOSS_EVENT_RETENTION + 10)],
        )

        # Act
        await read_list(fake_redis, boundary.loss_events_key)
        # Assert
        assert boundary.loss_events[0].from_time == LOSS_EVENT_RETENTION + 9

    async def test_loss_events_are_capped_newest_first_check_5(
        self, fake_redis: FakeAsyncRedis
    ) -> None:
        # Arrange
        boundary = _boundary(fake_redis)

        await boundary.advance(
            boundary_time=NOW,
            origin=BoundaryOrigin.RE_ANCHORED,
            last_request_end=NOW,
            identities={},
            loss_events=[_event(n) for n in range(LOSS_EVENT_RETENTION + 10)],
        )

        # Act
        await read_list(fake_redis, boundary.loss_events_key)
        # Assert
        assert boundary.loss_events[-1].from_time == 10

    async def test_failed_advance_leaves_memory_and_checkpoint_untouched(self) -> None:
        # Arrange
        server = FakeServer()
        redis = FakeAsyncRedis(server=server)
        boundary = _boundary(redis)
        await boundary.advance(
            boundary_time=1_000,
            origin=BoundaryOrigin.PROVEN,
            last_request_end=1_000,
            identities={"kept": 1_000},
        )
        before = boundary.checkpoint

        server.connected = False
        with suppress(RedisConnectionError):
            await boundary.advance(
                boundary_time=2_000,
                origin=BoundaryOrigin.PROVEN,
                last_request_end=2_000,
                identities={"lost": 2_000},
            )
        with suppress(RedisConnectionError):
            await boundary.record_identity("lost-too", 2_000)
        # Act
        server.connected = True

        # Assert
        assert boundary.checkpoint == before
        await redis.aclose()

    async def test_failed_advance_leaves_memory_and_checkpoint_untouched_check_2(self) -> None:
        # Arrange
        server = FakeServer()
        redis = FakeAsyncRedis(server=server)
        boundary = _boundary(redis)
        await boundary.advance(
            boundary_time=1_000,
            origin=BoundaryOrigin.PROVEN,
            last_request_end=1_000,
            identities={"kept": 1_000},
        )

        server.connected = False
        with suppress(RedisConnectionError):
            await boundary.advance(
                boundary_time=2_000,
                origin=BoundaryOrigin.PROVEN,
                last_request_end=2_000,
                identities={"lost": 2_000},
            )
        with suppress(RedisConnectionError):
            await boundary.record_identity("lost-too", 2_000)
        # Act
        server.connected = True

        # Assert
        assert dict(boundary.window) == {"kept": 1_000}
        await redis.aclose()

    async def test_failed_advance_leaves_memory_and_checkpoint_untouched_check_3(self) -> None:
        # Arrange
        server = FakeServer()
        redis = FakeAsyncRedis(server=server)
        boundary = _boundary(redis)
        await boundary.advance(
            boundary_time=1_000,
            origin=BoundaryOrigin.PROVEN,
            last_request_end=1_000,
            identities={"kept": 1_000},
        )

        server.connected = False
        with suppress(RedisConnectionError):
            await boundary.advance(
                boundary_time=2_000,
                origin=BoundaryOrigin.PROVEN,
                last_request_end=2_000,
                identities={"lost": 2_000},
            )
        with suppress(RedisConnectionError):
            await boundary.record_identity("lost-too", 2_000)
        # Act
        server.connected = True

        # Assert
        assert await as_bytes(redis.hget(boundary.checkpoint_key, "boundary_time")) == b"1000"
        await redis.aclose()
