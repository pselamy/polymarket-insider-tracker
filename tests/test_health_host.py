"""The health bind address is configurable without changing its default."""

import pytest
from hypothesis import given
from hypothesis import strategies as st

from polymarket_insider_tracker.config import Settings
from polymarket_insider_tracker.config_summary import print_config_summary
from polymarket_insider_tracker.ingestor.health import HealthMonitor
from polymarket_insider_tracker.pipeline import Pipeline
from tests.fakes import make_test_settings


def settings_groups() -> dict[str, object]:
    base = make_test_settings()
    return {
        name: getattr(base, name)
        for name in (
            "database",
            "redis",
            "polygon",
            "polymarket",
            "discord",
            "telegram",
            "detector",
        )
    }


def host_settings(host: str) -> Settings:
    return Settings.model_validate({**settings_groups(), "HEALTH_HOST": host})


def test_default_host(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("HEALTH_HOST", raising=False)
    settings = make_test_settings()
    assert settings.health_host == "0.0.0.0"


def test_host_loads_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("HEALTH_HOST", "127.0.0.1")
    settings = Settings.model_validate(settings_groups())
    assert settings.health_host == "127.0.0.1"


@given(st.text(alphabet=" \t\n\r", max_size=20))
def test_blank_host_rejected(host: str) -> None:
    with pytest.raises(ValueError, match="HEALTH_HOST must not be blank"):
        host_settings(host)


@given(st.text(min_size=1).filter(lambda value: bool(value.strip())))
def test_nonblank_host_preserved(host: str) -> None:
    settings = host_settings(host)
    assert settings.health_host == host


def test_summary_reports_host(capsys: pytest.CaptureFixture[str]) -> None:
    settings = make_test_settings()
    settings.health_host = "127.0.0.1"
    print_config_summary(settings)
    assert "Health Host: 127.0.0.1" in capsys.readouterr().out


@pytest.mark.asyncio
@pytest.mark.parametrize("host", ["127.0.0.1", "0.0.0.0"])
async def test_server_binds_requested_host(host: str) -> None:
    monitor = HealthMonitor()
    await monitor.start_http_server(port=0, host=host)
    try:
        assert monitor.http_addresses[0][0] == host
    finally:
        await monitor.stop_http_server()


class HealthPipeline(Pipeline):
    async def start_health_for_test(self) -> None:
        await self._start_health_server()


@pytest.mark.asyncio
async def test_pipeline_binds_configured_host() -> None:
    settings = make_test_settings()
    settings.health_host = "127.0.0.1"
    settings.health_port = 0
    pipeline = HealthPipeline(settings)
    await pipeline.start_health_for_test()
    try:
        assert pipeline.health_monitor.http_addresses[0][0] == "127.0.0.1"
    finally:
        await pipeline.health_monitor.stop_http_server()
        await pipeline.health_monitor.stop()


def test_service_checks_disclose_health_host() -> None:
    from pathlib import Path

    # Arrange
    path = Path(__file__).resolve().parents[1] / "docs/service-checks.md"
    required = ("HEALTH_HOST", "0.0.0.0", "127.0.0.1", "unauthenticated")

    # Act
    services = path.read_text(encoding="utf-8")

    # Assert
    assert all(item in services for item in required)


def test_example_documents_health_host() -> None:
    from pathlib import Path

    example = (Path(__file__).resolve().parents[1] / ".env.example").read_text(encoding="utf-8")
    assert all(
        item in example
        for item in ("HEALTH_HOST=0.0.0.0", "HEALTH_HOST=127.0.0.1", "Unauthenticated")
    )
