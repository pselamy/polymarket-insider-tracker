"""Configuration boundaries for the delivery deduplication expiry."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import pytest
from fakeredis import FakeAsyncRedis
from pydantic import ValidationError

from polymarket_insider_tracker.__main__ import validate_config
from polymarket_insider_tracker.alerter.history import AlertHistory
from polymarket_insider_tracker.config import DetectorSettings
from tests.fakes.redis_await import key_count


def _run_with_zero_window(
    tmp_path: Path, args: tuple[str, ...]
) -> subprocess.CompletedProcess[str]:
    env = {**os.environ, "DATABASE_URL": "postgresql+psycopg://test:test@localhost/test"}
    env["DETECTOR_DEDUP_WINDOW_SECONDS"] = "0"
    return subprocess.run(
        [sys.executable, "-m", "polymarket_insider_tracker", *args],
        cwd=tmp_path,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )


@pytest.mark.parametrize("args", [(), ("--config-check",)])
def test_zero_window_rejects_startup_and_config_check(
    tmp_path: Path, args: tuple[str, ...]
) -> None:
    # Arrange / Act
    result = _run_with_zero_window(tmp_path, args)
    # Assert
    assert result.returncode == 2


@pytest.mark.parametrize("args", [(), ("--config-check",)])
def test_zero_window_reports_validation_message(tmp_path: Path, args: tuple[str, ...]) -> None:
    # Arrange / Act
    result = _run_with_zero_window(tmp_path, args)
    # Assert
    assert "DETECTOR_DEDUP_WINDOW_SECONDS: has an invalid value" in result.stderr


async def test_zero_window_cannot_reach_delivery_redis(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    # Arrange
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("DETECTOR_DEDUP_WINDOW_SECONDS", "0")
    redis = FakeAsyncRedis()
    # Act
    try:
        settings = DetectorSettings()
        history = AlertHistory(redis, dedup_window_seconds=settings.dedup_window_seconds)
        await history.record_channel_delivery("discord", "wallet", "market")
    except ValidationError:
        pass
    # Assert
    assert await key_count(redis) == 0


async def test_smallest_window_records_a_positive_redis_expiry(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    # Arrange
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("DETECTOR_DEDUP_WINDOW_SECONDS", "1")
    settings = DetectorSettings()
    redis = FakeAsyncRedis()
    history = AlertHistory(redis, dedup_window_seconds=settings.dedup_window_seconds)
    # Act
    await history.record_channel_delivery("discord", "wallet", "market")
    ttl = await redis.ttl(history.get_channel_dedup_key("discord", "wallet", "market"))
    # Assert
    assert ttl == 1


def test_zero_window_validation_message_in_process(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    # Arrange
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("DATABASE_URL", "postgresql+psycopg://test:test@localhost/test")
    monkeypatch.setenv("DETECTOR_DEDUP_WINDOW_SECONDS", "0")
    # Act
    validate_config()
    message = capsys.readouterr().err
    # Assert
    assert "DETECTOR_DEDUP_WINDOW_SECONDS: has an invalid value" in message
