"""Channel delivery state, lease defaults, and atomic transaction boundaries."""

from datetime import UTC, datetime

import pytest
from fakeredis import FakeAsyncRedis
from hypothesis import given
from hypothesis import strategies as st

from polymarket_insider_tracker.alerter.history import AlertHistory
from tests.fakes.redis_history import DelegatingPipeline, DelegatingRedis


class TransactionRecordingRedis(DelegatingRedis):
    """Record the transaction mode while delegating to a real Redis fake."""

    transaction_mode: bool | None = None

    def pipeline(self, transaction: bool = True) -> DelegatingPipeline:
        self.transaction_mode = transaction
        return super().pipeline(transaction=transaction)


@pytest.mark.parametrize("kind", ["delivery", "ambiguous"])
async def test_recorded_timestamp_is_utc(kind: str) -> None:
    # Arrange
    redis = FakeAsyncRedis()
    history = AlertHistory(redis)
    if kind == "delivery":
        await history.record_channel_delivery("discord", "wallet", "market")
        key = history.get_channel_dedup_key("discord", "wallet", "market")
    else:
        await history.record_channel_ambiguous("discord", "wallet", "market")
        key = history.get_channel_ambiguous_key("discord", "wallet", "market")
    # Act
    value = await redis.get(key)
    timestamp = datetime.fromisoformat(value.decode())
    # Assert
    assert timestamp.tzinfo == UTC


@pytest.mark.parametrize("kind", ["claim", "extend", "ambiguous"])
async def test_default_ambiguity_lease_is_sixty_seconds(kind: str) -> None:
    # Arrange
    redis = FakeAsyncRedis()
    history = AlertHistory(redis)
    key = history.get_channel_ambiguous_key("discord", "wallet", "market")
    # Act
    if kind == "ambiguous":
        await history.record_channel_ambiguous("discord", "wallet", "market")
    else:
        token = await history.claim_channel_send("discord", "wallet", "market")
        if kind == "extend":
            await history.extend_channel_claim("discord", "wallet", "market", token or "")
    ttl = await redis.ttl(key)
    # Assert
    assert ttl == 60


async def test_compare_owner_opens_transactional_pipeline() -> None:
    # Arrange
    redis = TransactionRecordingRedis(FakeAsyncRedis())
    history = AlertHistory(redis)
    # Act
    await history.release_channel_claim("discord", "wallet", "market", "token")
    # Assert
    assert redis.transaction_mode is True


@given(ttl=st.integers(min_value=1, max_value=3600))
async def test_ambiguity_lease_uses_requested_duration(ttl: int) -> None:
    # Arrange
    redis = FakeAsyncRedis()
    history = AlertHistory(redis)
    key = history.get_channel_ambiguous_key("discord", "wallet", "market")
    # Act
    await history.record_channel_ambiguous("discord", "wallet", "market", ttl=ttl)
    actual = await redis.ttl(key)
    # Assert
    assert actual == ttl
