"""``build_components`` wiring: the scorer and alert history get their configured settings."""

from collections.abc import AsyncIterator, Awaitable

import pytest

from polymarket_insider_tracker import pipeline_components
from polymarket_insider_tracker.config import PolygonSettings, Settings
from polymarket_insider_tracker.detector.models import SizeAnomalySignal
from polymarket_insider_tracker.detector.scorer import SignalBundle
from polymarket_insider_tracker.ingestor.models import MarketMetadata, TradeEvent
from polymarket_insider_tracker.ingestor.trade_poller import IngestionState
from polymarket_insider_tracker.pipeline_components import (
    PipelineComponents,
    build_components,
    build_funding_tracer,
    ping_redis,
)
from polymarket_insider_tracker.profiler.chain import PolygonClient
from polymarket_insider_tracker.storage.database import DatabaseManager
from tests.closeness import is_close
from tests.fakes import FakeAsyncWeb3, FakeEth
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


def test_alert_history_receives_the_configured_dedup_window(
    components: PipelineComponents,
) -> None:
    history = components.alert_dispatcher.history
    assert history is not None
    assert history.dedup_ttl == 1234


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


async def test_built_scorer_assesses_with_the_configured_threshold(
    components: PipelineComponents, sample_trade: TradeEvent
) -> None:
    bundle = SignalBundle(
        trade_event=sample_trade, size_anomaly_signal=_niche_size_signal(sample_trade)
    )

    assessment = await components.risk_scorer.assess(bundle)

    assert is_close(components.risk_scorer.alert_threshold, 0.4)
    assert assessment.signals_triggered == 1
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


async def test_failure_after_opening_the_database_disposes_it_and_closes_redis(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    disposed: list[bool] = []

    class _RecordingDatabase(DatabaseManager):
        async def dispose_async(self) -> None:
            disposed.append(True)
            await super().dispose_async()

    _ClosableRedis.closed = False
    monkeypatch.setattr(pipeline_components, "Redis", _ClosableRedis)
    monkeypatch.setattr(pipeline_components, "DatabaseManager", _RecordingDatabase)
    monkeypatch.setattr(pipeline_components, "TradePoller", _ExplodingPoller)

    with pytest.raises(RuntimeError, match="poller wiring failed"):
        await build_components(
            make_test_settings(),
            dry_run=True,
            on_trade=_ignore_trade,
            on_ingestion_state=_ignore_state,
        )

    assert disposed == [True]
    assert _ClosableRedis.closed is True


async def test_failure_opening_the_database_still_closes_redis(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _ClosableRedis.closed = False
    monkeypatch.setattr(pipeline_components, "Redis", _ClosableRedis)
    monkeypatch.setattr(pipeline_components, "DatabaseManager", _ExplodingDatabase)

    with pytest.raises(RuntimeError, match="database wiring failed"):
        await build_components(
            make_test_settings(),
            dry_run=True,
            on_trade=_ignore_trade,
            on_ingestion_state=_ignore_state,
        )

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
    client = _AsyncPing()
    await ping_redis(client)
    assert client.pings == 1


async def test_ping_redis_rejects_a_reply_that_cannot_be_awaited() -> None:
    with pytest.raises(TypeError, match="not awaitable"):
        await ping_redis(_SyncPing())


def test_funding_tracer_sends_logs_to_publicnode() -> None:
    settings = make_test_settings().model_copy(
        update={
            "polygon": PolygonSettings.model_validate(
                {
                    "POLYGON_RPC_URL": "https://polygon-mainnet.g.alchemy.com/v2/test-key",
                    "POLYGON_FALLBACK_RPC_URL": "https://polygon-bor.publicnode.com",
                }
            )
        }
    )
    client = PolygonClient(settings.polygon.rpc_url, web3=FakeAsyncWeb3(FakeEth()))

    tracer = build_funding_tracer(settings, client)

    assert tracer.log_provider_label == "polygon-bor.publicnode.com"


def test_funding_tracer_keeps_logs_on_the_primary_client() -> None:
    settings = make_test_settings()
    client = PolygonClient(settings.polygon.rpc_url, web3=FakeAsyncWeb3(FakeEth()))

    tracer = build_funding_tracer(settings, client)

    assert tracer.log_provider_label == "funding"
