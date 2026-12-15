"""HTTP observations of pipeline state through the running health server."""

import aiohttp
import pytest
from fakeredis import FakeAsyncRedis
from tests.fakes import (
    FakeClock,
    FakeEth,
    FakeV2TradesServer,
    make_test_settings,
    terminal,
    wire_pipeline,
)
from tests.integration._journey_harness import POLL_START, run_until, running_pipeline

from polymarket_insider_tracker.pipeline import PipelineState
from polymarket_insider_tracker.storage.database import DatabaseManager


@pytest.mark.story("API-04.AC-2", "API-07.AC-3", "API-09.AC-3")
@pytest.mark.story_fixed_config("hermetic")
@pytest.mark.asyncio
async def test_worker_failure_outranks_unreachable_database_over_http(
    unused_tcp_port: int, fake_redis: FakeAsyncRedis
) -> None:
    clock = FakeClock(POLL_START)
    server = FakeV2TradesServer(clock=clock)
    database = DatabaseManager("postgresql+psycopg://tracker@127.0.0.1:1/unreachable")
    pipeline = await wire_pipeline(
        make_test_settings(health_port=unused_tcp_port),
        redis=fake_redis,
        eth=FakeEth(),
        db_manager=database,
        trades=server,
        poll_clock=clock,
    )
    async with running_pipeline(pipeline):
        await run_until(lambda: bool(server.requests))
        server.fail_next(terminal(401))
        await run_until(lambda: pipeline.state is PipelineState.ERROR)
        async with aiohttp.ClientSession() as session:
            async with session.get(f"http://127.0.0.1:{unused_tcp_port}/ready") as response:
                body = await response.json()
                assert response.status == 503
                assert body["reason"] == "ingestion_worker_failed"
                assert body["components"]["database"] == "down"
                assert body["components"]["ingestion"] == "down"
            async with session.get(f"http://127.0.0.1:{unused_tcp_port}/health") as response:
                body = await response.json()
                assert body["last_acquisition_time"] is not None
                assert body["last_error"] is not None
                assert "Failed to persist terminal error" in body["last_error"]
