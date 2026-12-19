"""``build_components`` wiring: the scorer and alert history get their configured settings."""

from collections.abc import AsyncIterator, Awaitable
from typing import cast

import pytest

from polymarket_insider_tracker import pipeline_components
from polymarket_insider_tracker.alerter.history import AlertHistory
from polymarket_insider_tracker.config import Settings
from polymarket_insider_tracker.detector.fresh_wallet import FreshWalletDetector
from polymarket_insider_tracker.detector.models import SizeAnomalySignal
from polymarket_insider_tracker.detector.scorer import SignalBundle
from polymarket_insider_tracker.detector.size_anomaly import SizeAnomalyDetector
from polymarket_insider_tracker.ingestor.models import MarketMetadata, TradeEvent
from polymarket_insider_tracker.ingestor.trade_poller import IngestionState
from polymarket_insider_tracker.pipeline_components import (
    PipelineComponents,
    build_components,
    ping_redis,
)
from polymarket_insider_tracker.profiler.analyzer import WalletAnalyzer
from polymarket_insider_tracker.storage.database import DatabaseManager
from tests.closeness import is_close
from tests.fakes.pipeline import make_test_settings


async def _ignore_trade(_trade: TradeEvent) -> None:
    return None


def _ignore_state(_state: IngestionState) -> None:
    return None


def _with_dedup_window(settings: Settings, seconds: int) -> Settings:
    detector = settings.detector.model_copy(update={"dedup_window_seconds": seconds})
    return settings.model_copy(update={"detector": detector})


@pytest.fixture
async def components() -> AsyncIterator[PipelineComponents]:
    """Production components over lazy connections; nothing is contacted or delivered."""
    settings = _with_dedup_window(make_test_settings(alert_threshold=0.4), 1234)
    built = await build_components(
        settings, dry_run=True, on_trade=_ignore_trade, on_ingestion_state=_ignore_state
    )
    yield built
    if built.db_manager is not None:
        await built.db_manager.dispose_async()
    await built.redis.aclose()


def test_alert_history_receives_the_configured_dedup_window_check_1(
    components: PipelineComponents,
) -> None:
    # Arrange
    # Act
    history = components.alert_dispatcher.history
    # Assert
    assert history is not None


def test_alert_history_receives_the_configured_dedup_window_check_2(
    components: PipelineComponents,
) -> None:
    # Arrange
    # Act
    history = components.alert_dispatcher.history
    # Assert
    assert cast(AlertHistory, history).dedup_ttl == 1234


@pytest.fixture
async def wired_components() -> AsyncIterator[PipelineComponents]:
    """Components built from settings that override the two detector fields."""
    settings = make_test_settings()
    detector = settings.detector.model_copy(
        update={
            "fresh_transaction_boundary": 7,
            "size_volume_threshold": 0.05,
        }
    )
    custom_settings = settings.model_copy(update={"detector": detector})
    built = await build_components(
        custom_settings,
        dry_run=True,
        on_trade=_ignore_trade,
        on_ingestion_state=_ignore_state,
    )
    yield built
    if built.db_manager is not None:
        await built.db_manager.dispose_async()
    await built.redis.aclose()


async def test_build_components_wires_a_fresh_wallet_detector(
    wired_components: PipelineComponents,
) -> None:
    # Arrange
    fresh_det = wired_components.fresh_wallet_detector

    # Act
    is_fresh_wallet_detector = isinstance(fresh_det, FreshWalletDetector)

    # Assert
    assert is_fresh_wallet_detector


async def test_build_components_wires_the_fresh_transaction_boundary(
    wired_components: PipelineComponents,
) -> None:
    # Arrange
    fresh_det = cast(FreshWalletDetector, wired_components.fresh_wallet_detector)

    # Act
    boundary = fresh_det.fresh_transaction_boundary

    # Assert
    assert boundary == 7


async def test_build_components_wires_a_size_anomaly_detector(
    wired_components: PipelineComponents,
) -> None:
    # Arrange
    size_det = wired_components.size_anomaly_detector

    # Act
    is_size_detector = isinstance(size_det, SizeAnomalyDetector)

    # Assert
    assert is_size_detector


async def test_build_components_wires_the_size_volume_threshold(
    wired_components: PipelineComponents,
) -> None:
    # Arrange
    size_det = cast(SizeAnomalyDetector, wired_components.size_anomaly_detector)

    # Act
    threshold = size_det.volume_threshold

    # Assert
    assert is_close(threshold, 0.05)


async def test_build_components_records_the_boundary_in_the_detector_config(
    wired_components: PipelineComponents,
) -> None:
    # Arrange
    detector_config = wired_components.detector_config

    # Act
    recorded = detector_config.fresh_transaction_boundary

    # Assert
    assert recorded == 7


def _niche_size_signal(trade: TradeEvent) -> SizeAnomalySignal:
    metadata = MarketMetadata(
        condition_id=trade.market_id, question="Wired?", description="", tokens=()
    )
    return SizeAnomalySignal(
        trade_event=trade,
        market_metadata=metadata,
        volume_impact=0.0,
        book_impact=0.2,
        is_niche_market=True,
        confidence=0.8,
        factors={},
    )


async def test_built_scorer_assesses_with_the_configured_threshold_check_1(
    components: PipelineComponents, sample_trade: TradeEvent
) -> None:
    # Arrange
    bundle = SignalBundle(
        trade_event=sample_trade, size_anomaly_signal=_niche_size_signal(sample_trade)
    )

    # Act
    await components.risk_scorer.assess(bundle)

    # Assert
    assert is_close(components.risk_scorer.alert_threshold, 0.4)


async def test_built_scorer_assesses_with_the_configured_threshold_check_2(
    components: PipelineComponents, sample_trade: TradeEvent
) -> None:
    # Arrange
    bundle = SignalBundle(
        trade_event=sample_trade, size_anomaly_signal=_niche_size_signal(sample_trade)
    )

    # Act
    assessment = await components.risk_scorer.assess(bundle)

    # Assert
    assert assessment.signals_triggered == 1


async def test_built_scorer_assesses_with_the_configured_threshold_check_3(
    components: PipelineComponents, sample_trade: TradeEvent
) -> None:
    # Arrange
    bundle = SignalBundle(
        trade_event=sample_trade, size_anomaly_signal=_niche_size_signal(sample_trade)
    )

    # Act
    assessment = await components.risk_scorer.assess(bundle)

    # Assert
    assert assessment.should_alert is True


class _ClosableRedis:
    """A lazy Redis stand-in that records whether it was closed."""

    closed = False

    @classmethod
    def from_url(cls, url: str) -> "_ClosableRedis":
        _ = url
        return cls()

    async def aclose(self) -> None:
        type(self).closed = True


class _ExplodingPoller:
    def __init__(self, *_args: object, **_kwargs: object) -> None:
        raise RuntimeError("poller wiring failed")


class _ExplodingDatabase:
    def __init__(self, *_args: object, **_kwargs: object) -> None:
        raise RuntimeError("database wiring failed")


async def test_failure_after_opening_the_database_disposes_it_and_closes_redis_check_1(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Arrange
    disposed: list[bool] = []

    class _RecordingDatabase(DatabaseManager):
        async def dispose_async(self) -> None:
            disposed.append(True)
            await super().dispose_async()

    _ClosableRedis.closed = False
    monkeypatch.setattr(pipeline_components, "Redis", _ClosableRedis)
    monkeypatch.setattr(pipeline_components, "DatabaseManager", _RecordingDatabase)
    monkeypatch.setattr(pipeline_components, "TradePoller", _ExplodingPoller)

    # Act
    with pytest.raises(RuntimeError, match="poller wiring failed"):
        await build_components(
            make_test_settings(),
            dry_run=True,
            on_trade=_ignore_trade,
            on_ingestion_state=_ignore_state,
        )

    # Assert
    assert disposed == [True]


async def test_failure_after_opening_the_database_disposes_it_and_closes_redis_check_2(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Arrange
    disposed: list[bool] = []

    class _RecordingDatabase(DatabaseManager):
        async def dispose_async(self) -> None:
            disposed.append(True)
            await super().dispose_async()

    _ClosableRedis.closed = False
    monkeypatch.setattr(pipeline_components, "Redis", _ClosableRedis)
    monkeypatch.setattr(pipeline_components, "DatabaseManager", _RecordingDatabase)
    monkeypatch.setattr(pipeline_components, "TradePoller", _ExplodingPoller)

    # Act
    with pytest.raises(RuntimeError, match="poller wiring failed"):
        await build_components(
            make_test_settings(),
            dry_run=True,
            on_trade=_ignore_trade,
            on_ingestion_state=_ignore_state,
        )

    # Assert
    assert _ClosableRedis.closed is True


async def test_failure_opening_the_database_still_closes_redis(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Arrange
    _ClosableRedis.closed = False
    monkeypatch.setattr(pipeline_components, "Redis", _ClosableRedis)
    monkeypatch.setattr(pipeline_components, "DatabaseManager", _ExplodingDatabase)

    # Act
    with pytest.raises(RuntimeError, match="database wiring failed"):
        await build_components(
            make_test_settings(),
            dry_run=True,
            on_trade=_ignore_trade,
            on_ingestion_state=_ignore_state,
        )

    # Assert
    assert _ClosableRedis.closed is True


class _AsyncPing:
    def __init__(self) -> None:
        self.pings = 0

    async def _answer(self) -> bool:
        self.pings += 1
        return True

    def ping(self) -> Awaitable[bool]:
        return self._answer()


class _SyncPing:
    def ping(self) -> bool:
        return True


async def test_ping_redis_awaits_an_awaitable_reply() -> None:
    # Arrange
    client = _AsyncPing()
    # Act
    await ping_redis(client)
    # Assert
    assert client.pings == 1


async def test_ping_redis_rejects_a_reply_that_cannot_be_awaited() -> None:
    # Arrange
    client = _SyncPing()
    # Act and assert
    with pytest.raises(TypeError, match="not awaitable"):
        await ping_redis(client)


async def test_build_components_wires_the_wallet_analyzer_fresh_threshold(
    wired_components: PipelineComponents,
) -> None:
    # Arrange
    fresh_det = cast(FreshWalletDetector, wired_components.fresh_wallet_detector)

    # Act
    analyzer = cast(WalletAnalyzer, fresh_det.wallet_analyzer)
    threshold = analyzer.fresh_threshold

    # Assert
    assert threshold == 7
