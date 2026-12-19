"""Offline checks for smoke client assembly."""

import asyncio
from pathlib import Path

import pytest
from scripts.e2e_smoke.clients import guarded_clients
from scripts.e2e_smoke.policy import Refused


@pytest.mark.asyncio
async def test_assembled_client_rejects_unlisted_destination(tmp_path: Path) -> None:
    # Arrange / Act
    clients = guarded_clients(
        tmp_path / "evidence", "https://polygon-rpc.com/", asyncio.get_running_loop()
    )
    try:
        with pytest.raises(Refused):
            await clients.client.get("https://example.com/")
    finally:
        await clients.close()


@pytest.mark.asyncio
async def test_assembly_injects_each_request_path(tmp_path: Path) -> None:
    # Arrange / Act
    clients = guarded_clients(
        tmp_path / "evidence", "https://polygon-rpc.com/", asyncio.get_running_loop()
    )

    # Assert
    assert (
        clients.injections.trades is clients.client,
        clients.injections.gamma is clients.client,
        clients.injections.polygon is not None,
        clients.injections.polygon_fallback is None,
        clients.injections.clob is clients.clob,
    ) == (True, True, True, True, True)
