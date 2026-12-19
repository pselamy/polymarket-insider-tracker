"""The CLOB substitute has no send path."""

from pathlib import Path

import pytest
from scripts.e2e_smoke.clob import RefusedClob
from scripts.e2e_smoke.counters import Counters
from scripts.e2e_smoke.policy import Refused


def test_clob_refusals_are_counted() -> None:
    clob = RefusedClob()
    with pytest.raises(Refused):
        clob.get_market("market")

    assert clob.refusals == 1


def test_clob_refusals_are_in_durable_counters(tmp_path: Path) -> None:
    counters = Counters(tmp_path)
    clob = RefusedClob()
    clob.on_refusal = lambda: counters.record("clob refusals")
    with pytest.raises(Refused):
        clob.get_market("market")

    assert Counters.summary(tmp_path)["clob refusals"] == 1
