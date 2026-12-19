"""The CLOB substitute has no send path."""

import pytest
from scripts.e2e_smoke.clob import RefusedClob
from scripts.e2e_smoke.policy import Refused


def test_clob_refusals_are_counted() -> None:
    clob = RefusedClob()
    with pytest.raises(Refused):
        clob.get_market("market")

    assert clob.refusals == 1
