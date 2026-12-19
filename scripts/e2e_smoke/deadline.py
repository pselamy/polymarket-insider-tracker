"""Run an evidence worker under a process-level deadline."""

from __future__ import annotations

import os
import signal
import subprocess
from collections.abc import Sequence


def run_with_deadline(command: Sequence[str], seconds: float) -> int:
    """Kill the worker at the deadline, even when it ignores cancellation."""
    process = subprocess.Popen(command, start_new_session=True)
    try:
        return process.wait(timeout=seconds)
    except subprocess.TimeoutExpired:
        os.killpg(process.pid, signal.SIGKILL)
        process.wait()
        return 124
