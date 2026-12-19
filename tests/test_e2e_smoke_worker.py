"""Offline checks for worker alert routing."""

import json
from pathlib import Path

import pytest
from scripts.e2e_smoke.capture import AlertCapture
from scripts.e2e_smoke.worker import CaptureChannel

from polymarket_insider_tracker.alerter.models import FormattedAlert


@pytest.mark.asyncio
async def test_worker_channel_delivers_to_local_capture(tmp_path: Path) -> None:
    capture = AlertCapture(tmp_path)
    await capture.start()
    alert = FormattedAlert("title", "body", {"title": "title"}, "body", "body")
    try:
        await CaptureChannel(capture).send(alert)
    finally:
        await capture.close()

    assert json.loads((tmp_path / "alert-000000.json").read_bytes()) == {
        "embeds": [{"title": "title"}]
    }
