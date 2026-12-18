"""Outcome-scoped uncapped share_of_side_volume aggregates."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from polymarket_insider_tracker.ingestor.archive.useful_outcome_share import (
    load_outcome_side_share_priors,
    share_from_priors,
)
from polymarket_insider_tracker.storage.models import Base
from tests.ingestor.featured_enrichment_harness import trade_row


def test_share_from_priors_includes_subject_and_stays_in_unit_interval() -> None:
    value, status = share_from_priors(
        Decimal("100"),
        outcome_side_prior=Decimal("900"),
        wallet_side_prior=Decimal("50"),
    )
    assert status == "ok"
    assert value == pytest.approx(150 / 1000)


def test_share_from_priors_first_print_is_one() -> None:
    value, status = share_from_priors(
        Decimal("40"),
        outcome_side_prior=Decimal("0"),
        wallet_side_prior=Decimal("0"),
    )
    assert status == "ok"
    assert value == 1.0


@pytest.mark.asyncio
async def test_load_outcome_side_share_priors_sums_token_side_without_cap() -> None:
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(engine, expire_on_commit=False)
    ts = datetime(2026, 12, 18, 12, 0, tzinfo=UTC)
    token = "tok-yes"
    async with factory() as session:
        session.add(
            trade_row(
                observation_id="p1",
                trade_ts=ts - timedelta(hours=1),
                wallet="0xw1",
                token_id=token,
                price="0.4",
                size="100",
            )
        )
        session.add(
            trade_row(
                observation_id="p2",
                trade_ts=ts - timedelta(minutes=30),
                wallet="0xw2",
                token_id=token,
                price="0.5",
                size="200",
            )
        )
        # Different token must not count.
        session.add(
            trade_row(
                observation_id="other",
                trade_ts=ts - timedelta(minutes=10),
                wallet="0xw1",
                token_id="tok-no",
                price="0.5",
                size="999",
            )
        )
        await session.flush()
        side_prior, wallet_prior = await load_outcome_side_share_priors(
            session,
            token_id=token,
            side="BUY",
            proxy_wallet="0xw1",
            trade_ts=ts,
        )
        # notional = price * size from harness
        assert side_prior == Decimal("40") + Decimal("100")
        assert wallet_prior == Decimal("40")
    await engine.dispose()
