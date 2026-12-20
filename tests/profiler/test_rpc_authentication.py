"""Offline regression coverage for rejected Polygon credentials (issue #437)."""

import pytest
from aiohttp import ClientResponseError
from hypothesis import given, settings, strategies as st

from polymarket_insider_tracker.profiler.chain import PolygonClient, RPCError
from tests.fakes.web3 import FakeAsyncWeb3, FakeEth


@given(st.sampled_from([401, 403]))
@settings(max_examples=2, deadline=None)
async def test_authentication_failure_stops_subsequent_rpc_attempts(status: int) -> None:
    # Arrange
    client = PolygonClient("https://example.invalid/secret", web3=FakeAsyncWeb3(FakeEth()))
    attempts = 0

    async def rejected(_eth: object) -> int:
        nonlocal attempts
        attempts += 1
        raise ClientResponseError(None, (), status=status)  # type: ignore[arg-type]

    # Act
    for _ in range(3):
        with pytest.raises(RPCError):
            await client._execute_with_retry("test", rejected)

    # Assert
    assert attempts == 1
