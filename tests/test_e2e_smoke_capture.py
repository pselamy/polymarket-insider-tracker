"""Offline checks for the smoke-run webhook capture."""

import httpx
import pytest
from scripts.e2e_smoke.capture import AlertCapture


@pytest.mark.asyncio
async def test_capture_records_the_posted_body() -> None:
    capture = AlertCapture()
    await capture.start()
    try:
        async with httpx.AsyncClient(trust_env=False) as client:
            await client.post(capture.url, content=b'{"alert":"example"}')
    finally:
        await capture.close()

    assert capture.bodies == [b'{"alert":"example"}']
