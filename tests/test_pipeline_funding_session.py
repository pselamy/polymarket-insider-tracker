"""Funding persistence must not hold a DB session across Polygon RPC."""

from __future__ import annotations

import pytest

import polymarket_insider_tracker.pipeline as pipeline_mod
from polymarket_insider_tracker.detector.models import FreshWalletSignal
from polymarket_insider_tracker.pipeline import Pipeline
from polymarket_insider_tracker.profiler.models import FundingChain
from tests.fakes import make_test_settings


class _SessionGate:
    depth = 0


class _SessionCtx:
    async def __aenter__(self) -> _SessionCtx:
        _SessionGate.depth += 1
        return self

    async def __aexit__(self, *_exc: object) -> None:
        _SessionGate.depth -= 1


class _FakeDbManager:
    def get_async_session(self) -> _SessionCtx:
        return _SessionCtx()


class _FakeRepo:
    def __init__(self, session: object) -> None:
        del session

    async def upsert(self, dto: object) -> None:
        del dto

    async def insert_many(self, rows: object) -> None:
        del rows


class _SessionAwareTracer:
    def __init__(self) -> None:
        self.depths: list[int] = []

    async def trace(self, address: str) -> FundingChain:
        self.depths.append(_SessionGate.depth)
        return FundingChain(target_address=address, chain=[])


async def test_funding_trace_runs_outside_db_session(
    monkeypatch: pytest.MonkeyPatch, fresh_wallet_signal: FreshWalletSignal
) -> None:
    monkeypatch.setattr(pipeline_mod, "WalletRepository", _FakeRepo)
    monkeypatch.setattr(pipeline_mod, "FundingRepository", _FakeRepo)
    pipeline = Pipeline(make_test_settings())
    tracer = _SessionAwareTracer()
    pipeline._db_manager = _FakeDbManager()  # type: ignore[assignment]
    pipeline._funding_tracer = tracer  # type: ignore[assignment]
    _SessionGate.depth = 0
    await pipeline._persist_wallet_and_funding(fresh_wallet_signal)
    assert tracer.depths == [0]
