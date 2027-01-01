"""The outer boundaries of a story, installed where the production assembly constructs them.

Production code is never edited: ``build_components`` still runs, and each boundary is replaced at
the one module-level name it is constructed through (``pytest.MonkeyPatch``, which AGENTS.md
permits for narrow boundary injection):

* trades query: ``FakeV2TradesServer`` on the default v2 URL, behind a transport that can serve a
  queued or persistent HTTP fault first (``trade_faults`` / ``trades_down``);
* Polygon JSON-RPC: ``FakeEth`` behind ``FakeAsyncWeb3``;
* CLOB SDK and gamma statistics: ``FakeBaseClobClient`` and ``FakeGammaClient``;
* Discord/Telegram: every ``httpx.AsyncClient`` built without an explicit transport is routed to
  the webhook fakes; any other host is refused and recorded, so no story reaches a real network;
* Redis/PostgreSQL: the story backends, with a probe-level Redis outage switch (``redis_outage``)
  and a session-level database outage switch (``database_outage``: every session the production
  ``DatabaseManager`` opens, the readiness probe's included, fails while it is set);
* on-chain funding history: ``transfer_logs``, the ERC-20 ``Transfer`` log index ``FakeEth`` serves.

Time: in-process stories run the poller and the health monitor on **one** ``FakeClock`` anchored at
the wall clock. Each acquisition cycle starts through a ``Pacer`` that a story can pause, so a story
can hold the pipeline between cycles and advance the shared clock deterministically. The
subprocess CLI stories use the real clock instead (``real_time=True``).
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from dataclasses import dataclass, field
from typing import Any

import httpx
import pytest
from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import AsyncSession
from tests.fakes import FakeBaseClobClient, FakeClock, FakeEth, FakeGammaClient, TransferLogIndex
from tests.fakes.alerts import FakeWebhookServer, discord_webhook, telegram_bot_api
from tests.fakes.trades import trade_row
from tests.fakes.trades_v2 import FakeV2TradesServer
from tests.fakes.v2_walk import v2_row
from tests.fakes.web3 import FakeAsyncWeb3
from tests.stories._backends import StoryBackends

import polymarket_insider_tracker.ingestor.clob_client as clob_module
import polymarket_insider_tracker.pipeline as pipeline_module
import polymarket_insider_tracker.pipeline_components as components_module
from polymarket_insider_tracker.ingestor.health import (
    ComponentCheckWaiter,
    ComponentStatus,
    HealthMonitor,
)
from polymarket_insider_tracker.ingestor.metadata_sync import MarketMetadataSync
from polymarket_insider_tracker.ingestor.trade_poller import TradePoller
from polymarket_insider_tracker.pipeline_components import Pingable, ping_redis
from polymarket_insider_tracker.profiler.chain import PolygonClient

DISCORD_HOST = "discord.com"
TELEGRAM_HOST = "api.telegram.org"
DISCORD_SECRET = "story-discord-secret-token"
TELEGRAM_SECRET = "424242:story-telegram-secret"
DISCORD_WEBHOOK = f"https://{DISCORD_HOST}/api/webhooks/4242/{DISCORD_SECRET}"


HANG = "hang"


@dataclass
class Outage:
    """A dependency outage switch: a guarded call raises ``state``, or never answers on ``HANG``."""

    state: Exception | str | None = None

    async def check(self) -> None:
        if self.state == HANG:
            await asyncio.Event().wait()
        if isinstance(self.state, Exception):
            raise self.state


def _probed_ping(outage: Outage) -> Callable[[Pingable], Awaitable[None]]:
    async def ping(client: Pingable) -> None:
        await outage.check()
        await ping_redis(client)

    return ping


class Pacer:
    """Gates acquisition cycles: free-running by default, or released one cycle at a time.

    The first cycle always runs; while paused, each later cycle waits for ``release``. A held
    poller has completed its previous cycle and its cadence sleep on the shared clock.
    """

    def __init__(self) -> None:
        self._free = True
        self._allowance = 0
        self._cycles = 0
        self._stopping = False
        self._changed = asyncio.Event()
        self.waiting = 0

    def restart(self) -> None:
        """A new poller is starting: its first cycle runs without a release."""
        self._cycles = 0
        self._allowance = 0
        self._stopping = False

    def let_go(self) -> None:
        """The pipeline is stopping: no cycle is held any longer."""
        self._stopping = True
        self._changed.set()

    def pause(self) -> None:
        """Hold the poller before its next cycle until ``release`` lets it continue."""
        self._free = False

    def release(self, cycles: int = 1) -> None:
        """Let ``cycles`` more acquisition cycles start."""
        self._allowance += cycles
        self._changed.set()

    async def before_cycle(self) -> None:
        self._cycles += 1
        if self._cycles == 1:
            return
        self.waiting += 1
        try:
            while not (self._free or self._stopping or self._allowance):
                self._changed.clear()
                await self._changed.wait()
        finally:
            self.waiting -= 1
        self._allowance = max(0, self._allowance - 1)


class _PacedTradePoller(TradePoller):
    """The production poller whose cycles start only when the story's pacer allows."""

    pacer: Pacer = Pacer()

    async def run_cycle(self) -> None:
        await self.pacer.before_cycle()
        await super().run_cycle()


@dataclass
class Boundaries:
    """Every outer boundary a story controls or observes."""

    clock: FakeClock
    trades: FakeV2TradesServer
    real_time: bool = False
    transfer_logs: TransferLogIndex = field(default_factory=TransferLogIndex)
    eth: FakeEth = field(init=False)
    discord: FakeWebhookServer = field(default_factory=discord_webhook)
    telegram: FakeWebhookServer = field(default_factory=telegram_bot_api)
    channel_failures: dict[str, httpx.Response] = field(default_factory=dict[str, httpx.Response])
    lost_responses: set[str] = field(default_factory=set[str])
    trade_faults: list[int] = field(default_factory=list[int])
    trades_down: int | None = None
    trade_requests: int = 0
    on_trade_request: Callable[[Boundaries], None] | None = None
    unrouted: list[httpx.Request] = field(default_factory=list[httpx.Request])
    redis_outage: Outage = field(default_factory=Outage)
    database_outage: Outage = field(default_factory=Outage)
    probe_waiter: ComponentCheckWaiter | None = None
    pacer: Pacer = field(init=False)

    def __post_init__(self) -> None:
        self.pacer = Pacer()
        self.eth = FakeEth(transaction_count=0, logs=self.transfer_logs)

    def await_probes_without_real_time_timeout(self) -> None:
        """Run real component probes without racing the wall-clock timeout."""
        self.probe_waiter = _await_without_deadline

    def route(self, request: httpx.Request) -> httpx.Response:
        """Send a delivery request to its webhook fake; anything else is refused and recorded.

        A host in ``lost_responses`` receives the payload but its response never arrives (a read
        timeout after the send), so the delivery outcome is unknown.
        """
        servers = {DISCORD_HOST: self.discord, TELEGRAM_HOST: self.telegram}
        server = servers.get(request.url.host)
        if server is None:
            self.unrouted.append(request)
            return httpx.Response(599, request=request)
        if request.url.host in self.lost_responses:
            server.requests.append(request)
            raise httpx.ReadTimeout(
                "story: the response to a sent payload was lost", request=request
            )
        failure = self.channel_failures.get(request.url.host)
        if failure is None:
            return server(request)
        server.requests.append(request)
        return failure

    def serve_trades(self, request: httpx.Request) -> httpx.Response:
        """Serve a queued or persistent trades fault first, else the v2 feed."""
        self.trade_requests += 1
        if self.on_trade_request is not None:
            self.on_trade_request(self)
        if self.trade_faults:
            return httpx.Response(self.trade_faults.pop(0), request=request)
        if self.trades_down is not None:
            return httpx.Response(self.trades_down, request=request)
        return self.trades(request)

    def now(self) -> int:
        """The trades feed's current instant (the shared fake clock, or wall time)."""
        return int(time.time()) if self.real_time else int(self.clock())

    def seed_history(self, rows: int = 2) -> None:
        """Publish ``rows`` historical trades so the first acquisition cycle can anchor."""
        now = self.now()
        for index in range(rows):
            row = trade_row(timestamp=now - 1 - 60 * index, transaction=index + 1, wallet=index + 1)
            self.trades.publish(v2_row(row))


def new_boundaries(*, real_time: bool = False) -> Boundaries:
    """Boundaries on one clock anchored at the current wall-clock instant."""
    clock = FakeClock(float(int(time.time())))
    trades = FakeV2TradesServer(clock=time.time if real_time else clock)
    return Boundaries(clock=clock, trades=trades, real_time=real_time)


def _sealed_async_client(boundaries: Boundaries) -> Callable[..., httpx.AsyncClient]:
    original = httpx.AsyncClient
    transport = httpx.MockTransport(boundaries.route)

    def build(*args: Any, **kwargs: Any) -> httpx.AsyncClient:
        kwargs.setdefault("transport", transport)
        return original(*args, **kwargs)

    return build


def _polygon_client(eth: FakeEth) -> Callable[..., PolygonClient]:
    def build(rpc_url: str, **kwargs: Any) -> PolygonClient:
        kwargs.update(web3=FakeAsyncWeb3(eth), retry_delay_seconds=0.0)
        return PolygonClient(rpc_url, max_requests_per_second=10_000.0, **kwargs)

    return build


def _poller_timing(boundaries: Boundaries) -> dict[str, Any]:
    if boundaries.real_time:
        return {}
    clock = boundaries.clock
    return {"clock": clock, "sleeper": clock.sleep, "random_source": lambda: 0.0}


def _trade_poller(boundaries: Boundaries) -> Callable[..., TradePoller]:
    def build(*args: Any, **kwargs: Any) -> TradePoller:
        client = httpx.AsyncClient(transport=httpx.MockTransport(boundaries.serve_trades))
        kwargs.update(http_client=client, **_poller_timing(boundaries))
        poller = _PacedTradePoller(*args, **kwargs)
        poller.pacer = boundaries.pacer
        return poller

    return build


def _metadata_sync(*args: Any, **kwargs: Any) -> MarketMetadataSync:
    kwargs.setdefault("gamma_client", FakeGammaClient())
    return MarketMetadataSync(*args, **kwargs)


def _clob_sdk(host: str) -> FakeBaseClobClient:
    _ = host
    return FakeBaseClobClient()


class _RedisFactory:
    """``Redis.from_url`` answering with a client on the story backend."""

    backends: StoryBackends

    @classmethod
    def from_url(cls, url: str) -> Redis:
        _ = url
        return cls.backends.redis_client()


def _redis_factory(backends: StoryBackends) -> Callable[[], type[_RedisFactory]]:
    class _Bound(_RedisFactory):
        pass

    _Bound.backends = backends
    return lambda: _Bound


Sessions = Callable[[], AbstractAsyncContextManager[AsyncSession]]


def _guarded_sessions(sessions: Sessions, outage: Outage) -> Sessions:
    @asynccontextmanager
    async def session() -> AsyncGenerator[AsyncSession]:
        await outage.check()
        async with sessions() as opened:
            yield opened

    return session


def _database_manager(
    monkeypatch: pytest.MonkeyPatch, backends: StoryBackends, outage: Outage
) -> Callable[..., Any]:
    def build(url: str, **kwargs: Any) -> Any:
        _ = kwargs
        manager = backends.database_manager(url)
        guarded = _guarded_sessions(manager.get_async_session, outage)
        monkeypatch.setattr(manager, "get_async_session", guarded)
        return manager

    return build


async def _await_without_deadline(
    check: Awaitable[ComponentStatus], _timeout: float
) -> ComponentStatus:
    return await check


def _probe_waiter(boundaries: Boundaries) -> ComponentCheckWaiter:
    async def wait(check: Awaitable[ComponentStatus], timeout: float) -> ComponentStatus:
        waiter = boundaries.probe_waiter or asyncio.wait_for
        return await waiter(check, timeout)

    return wait


def _share_clock(monkeypatch: pytest.MonkeyPatch, boundaries: Boundaries) -> None:
    if boundaries.real_time:
        return
    kwdefaults = HealthMonitor.__init__.__kwdefaults__
    assert kwdefaults is not None
    monkeypatch.setitem(kwdefaults, "clock", boundaries.clock)
    monkeypatch.setitem(kwdefaults, "component_check_waiter", _probe_waiter(boundaries))


def install_boundaries(
    monkeypatch: pytest.MonkeyPatch, boundaries: Boundaries, backends: StoryBackends
) -> None:
    """Replace each outer boundary at the name the production assembly constructs it through."""
    monkeypatch.setattr(httpx, "AsyncClient", _sealed_async_client(boundaries))
    monkeypatch.setattr(components_module, "PolygonClient", _polygon_client(boundaries.eth))
    monkeypatch.setattr(components_module, "TradePoller", _trade_poller(boundaries))
    monkeypatch.setattr(components_module, "MarketMetadataSync", _metadata_sync)
    monkeypatch.setattr(clob_module, "BaseClobClient", _clob_sdk)
    monkeypatch.setattr(components_module, "_redis_factory", _redis_factory(backends))
    monkeypatch.setattr(
        components_module,
        "DatabaseManager",
        _database_manager(monkeypatch, backends, boundaries.database_outage),
    )
    monkeypatch.setattr(pipeline_module, "ping_redis", _probed_ping(boundaries.redis_outage))
    _share_clock(monkeypatch, boundaries)
