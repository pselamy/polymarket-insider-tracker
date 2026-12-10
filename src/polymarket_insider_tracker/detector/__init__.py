"""Anomaly detection layer.

Distinguishes operational scoring components (SizeAnomalyDetector, RiskScorer)
from pre-T027 non-scoring proxy-wallet observations (FreshWalletDetector).
"""

from polymarket_insider_tracker.detector.fresh_wallet import FreshWalletDetector
from polymarket_insider_tracker.detector.models import (
    FreshWalletSignal,
    RiskAssessment,
    SizeAnomalySignal,
)
from polymarket_insider_tracker.detector.scorer import RiskScorer, SignalBundle
from polymarket_insider_tracker.detector.size_anomaly import SizeAnomalyDetector

__all__ = [
    "FreshWalletDetector",
    "FreshWalletSignal",
    "RiskAssessment",
    "RiskScorer",
    "SignalBundle",
    "SizeAnomalyDetector",
    "SizeAnomalySignal",
]
