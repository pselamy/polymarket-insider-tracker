"""A health monitor that also reports the default alert path (FR-022a, T029)
and configured alert-channel circuit breaker states (#471).

The ``alert_path`` object is informational: it never changes the overall status, the HTTP status
code, ``/ready``, ``/live`` or ``/metrics``, because an unreachable default is a disclosed
posture (DECISION D2 R0), not a fault. An open alert-channel circuit breaker degrades ``/health``
(and ``/metrics``) without failing ``/ready``, and clears automatically when delivery recovers.
"""

from __future__ import annotations

import dataclasses
import logging
from abc import abstractmethod
from collections.abc import Mapping
from typing import Protocol

from polymarket_insider_tracker.detector.alert_path import (
    AlertPathReport,
    alert_path_report,
    log_alert_path,
    scorer_alert_path_report,
)
from polymarket_insider_tracker.detector.scorer import RiskScorer
from polymarket_insider_tracker.ingestor.health import (
    ComponentStatus,
    HealthMonitor,
    HealthReport,
    HealthStatus,
)
from polymarket_insider_tracker.ingestor.volume_observation import JsonValue


class AlertChannelStatusProvider(Protocol):
    """Source of per-channel circuit breaker snapshots for ``/health``."""

    @abstractmethod
    def get_circuit_status(self) -> Mapping[str, Mapping[str, JsonValue]]:
        """Return the current circuit breaker status keyed by channel name."""


class AlertPathHealthMonitor(HealthMonitor):
    """``HealthMonitor`` whose ``/health`` body carries the alert-path report and channel states.

    Until a scorer is bound the report uses ``threshold`` with the default weights; once bound it
    is recomputed from the scorer's effective threshold and weights on every answer, so ``/health``
    and the startup record cannot disagree with the scorer (deprecated ``set_weights`` included).
    """

    def __init__(self, threshold: float) -> None:
        super().__init__()
        self._threshold = threshold
        self._scorer: RiskScorer | None = None
        self._dispatcher: AlertChannelStatusProvider | None = None

    @property
    def alert_path(self) -> AlertPathReport:
        """The report for the bound scorer, or for ``threshold`` before one is bound."""
        if self._scorer is None:
            return alert_path_report(self._threshold)
        return scorer_alert_path_report(self._scorer)

    def bind_scorer(self, scorer: RiskScorer, logger: logging.Logger) -> None:
        """Report from ``scorer`` from now on and emit the startup record (WARNING when
        unreachable, INFO otherwise)."""
        self._scorer = scorer
        log_alert_path(logger, self.alert_path)

    def bind_dispatcher(self, dispatcher: AlertChannelStatusProvider) -> None:
        """Report configured alert-channel circuit breaker states on ``/health``."""
        self._dispatcher = dispatcher

    def _alert_channels(self) -> dict[str, JsonValue]:
        if self._dispatcher is None:
            return {}
        return {
            name: dict(status) for name, status in self._dispatcher.get_circuit_status().items()
        }

    def _has_open_alert_channel(self) -> bool:
        if self._dispatcher is None:
            return False
        return any(
            bool(status.get("is_open")) for status in self._dispatcher.get_circuit_status().values()
        )

    async def evaluate_overall_health(
        self,
    ) -> tuple[HealthReport, dict[str, ComponentStatus], HealthStatus]:
        report, components, overall = await super().evaluate_overall_health()
        if overall == HealthStatus.HEALTHY and self._has_open_alert_channel():
            overall = HealthStatus.DEGRADED
            self._set_prometheus_health_status(overall)
            report = dataclasses.replace(report, status=overall)
        return report, components, overall

    def _build_health_body(
        self,
        report: HealthReport,
        components: dict[str, ComponentStatus],
        overall_status: HealthStatus,
        now: float,
    ) -> dict[str, JsonValue]:
        body = super()._build_health_body(report, components, overall_status, now)
        return {
            **body,
            "alert_path": dict(self.alert_path.fields()),
            "alert_channels": self._alert_channels(),
        }
