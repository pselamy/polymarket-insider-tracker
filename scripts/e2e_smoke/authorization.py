"""Validate the prerequisites for a future guarded smoke run.

This module does not start the pipeline or provide an egress boundary.
"""

from __future__ import annotations

import math
from dataclasses import dataclass


@dataclass(frozen=True)
class Authorization:
    """A bounded run's explicit authorization and request budget."""

    reference: str
    request_budget: int
    minutes: float = 30

    def __post_init__(self) -> None:
        if not self.reference.strip():
            raise ValueError("authorization reference is required")
        if self.request_budget != 3200:
            raise ValueError("request budget must be 3200")
        if not math.isfinite(self.minutes) or self.minutes <= 0:
            raise ValueError("minutes must be finite and positive")
