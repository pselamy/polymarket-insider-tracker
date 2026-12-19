"""Exercise the process deadline without any network."""

import sys
import time

from scripts.e2e_smoke.deadline import run_with_deadline


def test_deadline_kills_a_stalled_worker() -> None:
    started = time.monotonic()

    result = run_with_deadline([sys.executable, "-c", "import time; time.sleep(60)"], 0.1)

    assert result == 124 and time.monotonic() - started < 5
