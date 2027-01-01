"""Redis volume records, kept apart from the CLOB metadata records.

Contract: ``specs/004-truthful-detection-contract/data-model.md`` section 1.4. Only the Gamma
refresh writes these records; the CLOB paths never do, so a CLOB write can never replace a
stamped volume with a volume-less record. A record outlives the 600 s recency rule (TTL 1,200 s)
so an old value stays readable as ``stale`` instead of vanishing.
"""

from __future__ import annotations

import hashlib
import json
import logging
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from typing import Literal

from redis.asyncio import Redis

from polymarket_insider_tracker.ingestor.gamma_client import Clock, GammaCrawl, GammaMarketStats
from polymarket_insider_tracker.ingestor.models import MarketMetadata
from polymarket_insider_tracker.ingestor.volume_observation import JsonValue, VolumeObservation
from polymarket_insider_tracker.redaction import redact_exception_message

logger = logging.getLogger(__name__)

DEFAULT_VOLUME_KEY_PREFIX = "polymarket:volume:"
VOLUME_RECORD_TTL_SECONDS = 1200
# Outlives a full keyset pass (2,000 tracked cursor hashes at 29 pages / 180 s is ~3.5 h)
# while still expiring if the refresher stops permanently.
CURSOR_RESET_TTL_SECONDS = 86_400
CRAWL_STATUS_KEY = "_crawl"
CURSOR_KEY = "_cursor:keyset-open-v1"
PASS_STATE_KEY = "_pass:keyset-open-v1"
CURSOR_RESET_KEY = "_cursor_resets:keyset-open-v1"
MAX_TRACKED_CURSOR_HASHES = 2000

CrawlOutcome = Literal["ok", "truncated", "failed"]
# P1 reason for a market with no volume record, by the outcome of the last crawl.
_UNAVAILABLE_BY_OUTCOME: dict[str, str] = {
    "ok": "absent_from_complete_crawl",
    "truncated": "crawl_truncated",
    "failed": "gamma_fetch_failed",
}
NO_VOLUME_RECORD = "no_volume_record"


def cursor_digest(cursor: str) -> str:
    """Opaque-safe digest used for cross-segment repetition checks without storing raw cursors."""
    return hashlib.sha256(cursor.encode("utf-8")).hexdigest()[:32]


@dataclass(frozen=True)
class KeysetPassState:
    """Start instant and seen cursor digests carried across keyset segments."""

    started_at: datetime | None
    seen_hashes: frozenset[str]


@dataclass(frozen=True)
class CursorResetState:
    """Consecutive keyset cursor resets persisted across process restarts."""

    count: int = 0
    reason: str | None = None


def _parse_reset_count(value: object) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        return 0
    return value


def _parse_reset_reason(value: object) -> str | None:
    return value if isinstance(value, str) and value else None


def _parse_reset_state(raw: str | bytes | None) -> CursorResetState:
    data = _decode_json_dict(raw)
    if data is None:
        return CursorResetState()
    count = _parse_reset_count(data.get("count"))
    if count == 0:
        return CursorResetState()
    return CursorResetState(count, _parse_reset_reason(data.get("reason")))


def _decode_json_dict(raw: str | bytes | None) -> dict[str, JsonValue] | None:
    if not raw:
        return None
    try:
        data: JsonValue = json.loads(raw)
    except ValueError:
        return None
    return data if isinstance(data, dict) else None


def _parse_utc(value: object) -> datetime | None:
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        return None
    return parsed.astimezone(UTC) if parsed.tzinfo is not None else None


def _string_set(value: JsonValue) -> frozenset[str]:
    if not isinstance(value, list):
        return frozenset()
    return frozenset(item for item in value if isinstance(item, str))


def _parse_pass_state(raw: str | bytes | None) -> KeysetPassState:
    data = _decode_json_dict(raw)
    if data is None:
        return KeysetPassState(None, frozenset())
    return KeysetPassState(_parse_utc(data.get("started_at")), _string_set(data.get("seen_hashes")))


def _serialize_pass_state(started_at: datetime | None, seen_hashes: set[str] | None) -> str:
    ordered = sorted(seen_hashes or ())[-MAX_TRACKED_CURSOR_HASHES:]
    return json.dumps(
        {
            "started_at": started_at.astimezone(UTC).isoformat() if started_at else None,
            "seen_hashes": ordered,
        }
    )


@dataclass(frozen=True)
class VolumeRecord:
    """A stored volume observation."""

    observation: VolumeObservation

    @classmethod
    def from_stats(cls, stats: GammaMarketStats) -> VolumeRecord:
        return cls(stats.volume_observation())

    def to_json(self) -> str:
        return json.dumps(
            {
                "observation": self.observation.to_record(),
            }
        )

    @classmethod
    def from_json(cls, text: str | bytes) -> VolumeRecord | None:
        """Read a stored record; ``None`` when it is not a volume record."""
        try:
            data: JsonValue = json.loads(text)
        except ValueError:
            return None
        if not isinstance(data, dict):
            return None
        observation = VolumeObservation.from_record(data.get("observation"))
        if observation is None:
            return None
        return cls(observation)


def crawl_outcome(crawl: GammaCrawl | None) -> CrawlOutcome:
    """``failed`` when no page was read (or the crawl raised), ``truncated`` on a partial read."""
    if crawl is None or crawl.pages_ok == 0:
        return "failed"
    return "truncated" if crawl.truncated else "ok"


class VolumePageWriteError(RuntimeError):
    """The observations and checkpoint could not be saved for this page."""


class RepeatedCursorError(RuntimeError):
    """A resumed keyset pass returned a cursor already seen in an earlier segment."""


def _record_seen_cursor(next_cursor: str, seen_hashes: set[str] | None) -> None:
    if seen_hashes is None:
        return
    digest = cursor_digest(next_cursor)
    if digest in seen_hashes:
        raise RepeatedCursorError("gamma listing returned a repeated cursor")
    seen_hashes.add(digest)


def _decode_utf8(raw: bytes) -> str | None:
    try:
        decoded = raw.decode("utf-8")
    except UnicodeDecodeError:
        logger.warning("gamma keyset cursor checkpoint is not valid UTF-8; clearing")
        return None
    return decoded or None


def _decode_cursor(raw: object) -> str | None:
    if isinstance(raw, bytes):
        return _decode_utf8(raw)
    return raw if isinstance(raw, str) and raw else None


class VolumeStore:
    """Reads and writes the per-market volume records and the last-crawl status."""

    def __init__(
        self,
        redis: Redis,
        *,
        key_prefix: str = DEFAULT_VOLUME_KEY_PREFIX,
        ttl_seconds: int = VOLUME_RECORD_TTL_SECONDS,
        clock: Clock | None = None,
    ) -> None:
        self._redis = redis
        self._prefix = key_prefix
        self._ttl = ttl_seconds
        self._clock = clock

    async def _write_one(self, stats: GammaMarketStats) -> bool:
        record = VolumeRecord.from_stats(stats)
        try:
            await self._redis.setex(self._prefix + stats.condition_id, self._ttl, record.to_json())
        except Exception as e:
            logger.warning(
                "Failed to store volume record %s: %s",
                stats.condition_id,
                redact_exception_message(e),
            )
            return False
        return True

    async def _read_cursor_with_status(self) -> tuple[str | None, bool]:
        raw = await self._redis.get(self._prefix + CURSOR_KEY)
        if raw is None:
            return None, False
        decoded = _decode_cursor(raw)
        if decoded is None:
            await self.clear_cursor()
            return None, True
        return decoded, False

    async def read_cursor(self) -> str | None:
        cursor, _cleared = await self._read_cursor_with_status()
        return cursor

    async def read_checkpoint(self) -> tuple[str | None, KeysetPassState, bool]:
        """Return ``(cursor, pass_state, cleared_malformed)`` for the next keyset segment."""
        cursor, cleared = await self._read_cursor_with_status()
        if cursor is None:
            return None, KeysetPassState(None, frozenset()), cleared
        state = _parse_pass_state(await self._redis.get(self._prefix + PASS_STATE_KEY))
        hashes = state.seen_hashes | {cursor_digest(cursor)}
        return cursor, KeysetPassState(state.started_at, hashes), False

    async def clear_cursor(self) -> None:
        await self._redis.delete(self._prefix + CURSOR_KEY, self._prefix + PASS_STATE_KEY)

    async def read_cursor_resets(self) -> CursorResetState:
        """Read the consecutive cursor reset streak saved in Redis."""
        return _parse_reset_state(await self._redis.get(self._prefix + CURSOR_RESET_KEY))

    async def write_cursor_resets(self, count: int, reason: str) -> None:
        """Persist the consecutive cursor reset count and latest opaque-safe reason."""
        payload = json.dumps({"count": count, "reason": reason})
        await self._redis.setex(self._prefix + CURSOR_RESET_KEY, CURSOR_RESET_TTL_SECONDS, payload)

    async def clear_cursor_resets(self) -> None:
        """Clear persisted cursor reset state after a complete keyset pass."""
        await self._redis.delete(self._prefix + CURSOR_RESET_KEY)

    async def write_observations(self, stats: dict[str, GammaMarketStats]) -> set[str]:
        """Store observations and return the condition IDs successfully saved."""
        written: set[str] = set()
        for observation in stats.values():
            if await self._write_one(observation):
                written.add(observation.condition_id)
        return written

    async def _persist_checkpoint(
        self,
        next_cursor: str | None,
        pass_started_at: datetime | None,
        seen_hashes: set[str] | None,
    ) -> None:
        if next_cursor is None:
            await self.clear_cursor()
            return
        if pass_started_at is not None or seen_hashes is not None:
            payload = _serialize_pass_state(pass_started_at, seen_hashes)
            await self._redis.setex(self._prefix + PASS_STATE_KEY, self._ttl, payload)
        await self._redis.setex(self._prefix + CURSOR_KEY, self._ttl, next_cursor)

    async def write_page(
        self,
        stats: dict[str, GammaMarketStats],
        next_cursor: str | None,
        *,
        pass_started_at: datetime | None = None,
        seen_hashes: set[str] | None = None,
    ) -> None:
        """Save all observations before advancing the checkpoint so a stop can replay the page."""
        if len(await self.write_observations(stats)) != len(stats):
            raise VolumePageWriteError("some observations could not be saved")
        if next_cursor is not None:
            _record_seen_cursor(next_cursor, seen_hashes)
        try:
            await self._persist_checkpoint(next_cursor, pass_started_at, seen_hashes)
        except Exception as exc:
            raise VolumePageWriteError(redact_exception_message(exc)) from exc

    def _remaining_complete_ttl(
        self, pass_started_at: datetime | None, now: datetime
    ) -> int | None:
        if pass_started_at is None:
            return None
        elapsed = (now.astimezone(UTC) - pass_started_at.astimezone(UTC)).total_seconds()
        if elapsed < 0 or elapsed >= self._ttl:
            return None
        return max(1, int(self._ttl - elapsed))

    def _complete_pass_start(
        self,
        crawl: GammaCrawl | None,
        pass_started_at: datetime | None,
        resumed: bool,
    ) -> datetime | None:
        if pass_started_at is not None:
            return pass_started_at
        if resumed or crawl is None:
            return None
        return crawl.started

    def _crawl_status_record(
        self,
        crawl: GammaCrawl | None,
        finished: datetime,
        pass_started_at: datetime | None,
        resumed: bool,
    ) -> tuple[dict[str, JsonValue], int]:
        outcome = crawl_outcome(crawl)
        payload: dict[str, JsonValue] = {
            "outcome": outcome,
            "finished_at": finished.astimezone(UTC).isoformat(),
        }
        if outcome != "ok":
            return payload, self._ttl
        start = self._complete_pass_start(crawl, pass_started_at, resumed)
        remaining = self._remaining_complete_ttl(start, finished)
        if remaining is None or start is None:
            payload["outcome"] = "expired"
            return payload, self._ttl
        payload["pass_started_at"] = start.astimezone(UTC).isoformat()
        return payload, remaining

    async def write_crawl_status(
        self,
        crawl: GammaCrawl | None,
        finished: datetime,
        *,
        pass_started_at: datetime | None = None,
        resumed: bool = False,
    ) -> None:
        payload, ttl = self._crawl_status_record(crawl, finished, pass_started_at, resumed)
        await self._redis.setex(self._prefix + CRAWL_STATUS_KEY, ttl, json.dumps(payload))

    async def write_crawl(self, crawl: GammaCrawl | None, finished: datetime) -> int:
        """Store a complete result supplied by a caller and return the number of records written."""
        written = len(await self.write_observations(crawl.stats)) if crawl is not None else 0
        await self.write_crawl_status(crawl, finished)
        return written

    def _pass_is_expired(self, status: dict[str, JsonValue]) -> bool:
        if self._clock is None:
            return False
        start = _parse_utc(status.get("pass_started_at"))
        return self._remaining_complete_ttl(start, self._clock()) is None

    async def _unavailable_reason(self) -> str:
        status = _decode_json_dict(await self._redis.get(self._prefix + CRAWL_STATUS_KEY))
        if status is None:
            return NO_VOLUME_RECORD
        outcome = str(status.get("outcome"))
        if outcome == "ok" and self._pass_is_expired(status):
            return NO_VOLUME_RECORD
        return _UNAVAILABLE_BY_OUTCOME.get(outcome, NO_VOLUME_RECORD)

    async def read(self, condition_id: str) -> VolumeRecord | None:
        raw = await self._redis.get(self._prefix + condition_id)
        return VolumeRecord.from_json(raw) if raw else None

    async def _read_or_none(self, condition_id: str) -> VolumeRecord | None:
        """The stored record, or ``None`` when Redis cannot be read: the volume is then simply
        unavailable and the CLOB metadata it would have been merged into stays usable."""
        try:
            return await self.read(condition_id)
        except Exception as e:
            logger.warning(
                "Failed to read volume record %s: %s", condition_id, redact_exception_message(e)
            )
            return None

    async def _reason_or_default(self) -> str:
        try:
            return await self._unavailable_reason()
        except Exception:
            return NO_VOLUME_RECORD

    async def merge(
        self, metadata: MarketMetadata, *, no_record_reason: str | None = None
    ) -> MarketMetadata:
        """``metadata`` with its stored volume record merged in.

        With no record the metadata keeps any legacy volume it carried; otherwise it is marked
        unavailable with ``no_record_reason`` or the reason the last crawl implies.
        """
        record = await self._read_or_none(metadata.condition_id)
        if record is None:
            if metadata.volume is not None:
                return metadata
            reason = no_record_reason or await self._reason_or_default()
            return replace(metadata, volume_unavailable_reason=reason)
        return replace(metadata, volume=record.observation)
