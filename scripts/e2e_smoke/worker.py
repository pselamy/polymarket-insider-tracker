"""Assemble the installed pipeline with the smoke guard and local alert sink."""

from __future__ import annotations

import asyncio
import dataclasses
from collections.abc import Callable
from pathlib import Path

import httpx
from scripts.e2e_smoke.capture import AlertCapture
from scripts.e2e_smoke.clients import guarded_clients
from scripts.e2e_smoke.counters import Counters
from scripts.e2e_smoke.settings import isolated_settings

from polymarket_insider_tracker.alerter.dispatcher import AlertDispatcher, DispatchResult
from polymarket_insider_tracker.alerter.models import FormattedAlert
from polymarket_insider_tracker.config import Settings
from polymarket_insider_tracker.detector.models import RiskAssessment
from polymarket_insider_tracker.detector.scorer import RiskScorer, SignalBundle
from polymarket_insider_tracker.ingestor.models import TradeEvent
from polymarket_insider_tracker.pipeline import Pipeline
from polymarket_insider_tracker.pipeline_components import build_components


class CaptureChannel:
    """Send formatted alerts only to the loopback capture listener."""

    name = "capture"

    def __init__(self, capture: AlertCapture) -> None:
        self._capture = capture

    async def send(self, alert: FormattedAlert) -> bool:
        async with httpx.AsyncClient(trust_env=False, follow_redirects=False) as client:
            response = await client.post(self._capture.url, json={"embeds": [alert.discord_embed]})
        return response.status_code == 204


class CountingScorer(RiskScorer):
    """Record each assessment returned by the real scorer."""

    def __init__(self, counters: Counters, threshold: float) -> None:
        super().__init__(alert_threshold=threshold)
        self._counters = counters

    async def assess(self, bundle: SignalBundle) -> RiskAssessment:
        assessment = await super().assess(bundle)
        self._counters.record("assessments scored")
        if assessment.should_alert:
            self._counters.record("assessments above threshold")
        return assessment


class CountingPipeline(Pipeline):
    """Count committed failure-only rows separately from scored assessments."""

    def __init__(self, settings: Settings, counters: Counters) -> None:
        super().__init__(settings, dry_run=False)
        self._counters = counters

    async def _persist_assessment(self, assessment: RiskAssessment) -> bool:
        written = await super()._persist_assessment(assessment)
        if written and assessment.delivery_disposition == "detector_failure":
            self._counters.record("detector failure rows persisted")
        return written


class CountingDispatcher(AlertDispatcher):
    """Count completed duplicate dispositions at the dispatch boundary."""

    _counters: Counters

    async def dispatch(
        self,
        alert: FormattedAlert,
        wallet_address: str | None = None,
        market_id: str | None = None,
        *,
        assessment: RiskAssessment | None = None,
    ) -> DispatchResult:
        result = await super().dispatch(alert, wallet_address, market_id, assessment=assessment)
        if result.disposition == "duplicate":
            self._counters.record("alerts duplicate")
        return result


async def run_worker(
    settings: Settings, directory: Path, on_counter_failure: Callable[[], None] | None = None
) -> None:
    """Run the actual pipeline over injected clients and a local-only alert channel."""
    settings = isolated_settings(settings)
    clients = guarded_clients(directory, settings.polygon.rpc_url, asyncio.get_running_loop())
    counters = Counters(directory, on_counter_failure)
    clients.clob.on_refusal = lambda: counters.record("clob refusals")
    capture = AlertCapture(directory)
    await capture.start()
    pipeline = CountingPipeline(settings, counters)

    async def on_trade(trade: TradeEvent) -> None:
        counters.record("trades ingested")
        await pipeline.process_trade(trade)

    try:
        components = await build_components(
            settings,
            dry_run=False,
            on_trade=on_trade,
            on_ingestion_state=pipeline.on_ingestion_state,
            injections=clients.injections,
        )
        dispatcher = CountingDispatcher(
            [CaptureChannel(capture)], history=components.alert_dispatcher.history
        )
        dispatcher._counters = counters
        pipeline.install_components(
            dataclasses.replace(
                components,
                risk_scorer=CountingScorer(counters, settings.detector.alert_threshold),
                alert_dispatcher=dispatcher,
            )
        )
        await pipeline.run()
    finally:
        await capture.close()
        await clients.close()
