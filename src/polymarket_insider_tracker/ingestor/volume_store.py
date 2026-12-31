"""Redis volume records, kept apart from the CLOB metadata records.

Contract: ``specs/004-truthful-detection-contract/data-model.md`` section 1.4. Only the Gamma
refresh writes these records; the CLOB paths never do, so a CLOB write can never replace a
stamped volume with a volume-less record. A record outlives the 600 s recency rule (TTL 1,200 s)
so an old value stays readable as ``stale`` instead of vanishing.
"""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from typing import Literal

from redis.asyncio import Redis

from polymarket_insider_tracker.ingestor.gamma_client import GammaCrawl, GammaMarketStats
from polymarket_insider_tracker.ingestor.models import MarketMetadata
from polymarket_insider_tracker.ingestor.volume_observation import JsonValue, VolumeObservation
from polymarket_insider_tracker.redaction import redact_exception_message

logger = logging.getLogger(__name__)

DEFAULT_VOLUME_KEY_PREFIX = "polymarket:volume:"
VOLUME_RECORD_TTL_SECONDS = 1200
CRAWL_STATUS_KEY = "_crawl"
CURSOR_KEY = "_cursor:keyset-open-v1"

CrawlOutcome = Literal["ok", "truncated", "failed"]
# P1 reason for a market with no volume record, by the outcome of the last crawl.
_UNAVAILABLE_BY_OUTCOME: dict[str, str] = {
    "ok": "absent_from_complete_crawl",
    "truncated": "crawl_truncated",
    "failed": "gamma_fetch_failed",
}
NO_VOLUME_RECORD = "no_volume_record"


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


class VolumeStore:
    """Reads and writes the per-market volume records and the last-crawl status."""

    def __init__(
        self,
        redis: Redis,
        *,
        key_prefix: str = DEFAULT_VOLUME_KEY_PREFIX,
        ttl_seconds: int = VOLUME_RECORD_TTL_SECONDS,
    ) -> None:
        self._redis = redis
        self._prefix = key_prefix
        self._ttl = ttl_seconds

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

    async def read_cursor(self) -> str | None:
        raw = await self._redis.get(self._prefix + CURSOR_KEY)
        if isinstance(raw, bytes):
            return raw.decode()
        return raw if isinstance(raw, str) else None

    async def clear_cursor(self) -> None:
        await self._redis.delete(self._prefix + CURSOR_KEY)

    async def write_observations(self, stats: dict[str, GammaMarketStats]) -> set[str]:
        """Store observations and return the condition IDs successfully saved."""
        written: set[str] = set()
        for observation in stats.values():
            if await self._write_one(observation):
                written.add(observation.condition_id)
        return written

    async def write_page(self, stats: dict[str, GammaMarketStats], next_cursor: str | None) -> None:
        """Save all observations before advancing the checkpoint so a stop can replay the page."""
        if len(await self.write_observations(stats)) != len(stats):
            raise VolumePageWriteError("some observations could not be saved")
        try:
            if next_cursor is None:
                await self.clear_cursor()
                return
            await self._redis.setex(self._prefix + CURSOR_KEY, self._ttl, next_cursor)
        except Exception as exc:
            raise VolumePageWriteError(redact_exception_message(exc)) from exc

    async def write_crawl_status(self, crawl: GammaCrawl | None, finished: datetime) -> None:
        status = json.dumps(
            {"outcome": crawl_outcome(crawl), "finished_at": finished.astimezone(UTC).isoformat()}
        )
        await self._redis.setex(self._prefix + CRAWL_STATUS_KEY, self._ttl, status)

    async def write_crawl(self, crawl: GammaCrawl | None, finished: datetime) -> int:
        """Store a complete result supplied by a caller and return the number of records written."""
        written = len(await self.write_observations(crawl.stats)) if crawl is not None else 0
        await self.write_crawl_status(crawl, finished)
        return written

    async def _unavailable_reason(self) -> str:
        raw = await self._redis.get(self._prefix + CRAWL_STATUS_KEY)
        return _UNAVAILABLE_BY_OUTCOME.get(self._outcome_text(raw), NO_VOLUME_RECORD)

    @staticmethod
    def _outcome_text(raw: str | bytes | None) -> str:
        try:
            status: JsonValue = json.loads(raw) if raw else None
        except ValueError:
            return ""
        return str(status.get("outcome")) if isinstance(status, dict) else ""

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
