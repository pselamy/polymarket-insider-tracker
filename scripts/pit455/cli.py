"""Shared flags for the two issue #455 research commands."""

from dataclasses import dataclass
from pathlib import Path

from absl import app, flags

from scripts.pit455.pages import hex_id

_FOLDER = flags.DEFINE_string("folder", None, "Local capture directory.")
_CONDITION = flags.DEFINE_string("condition", None, "Market condition ID (0x hex).")
_START = flags.DEFINE_integer("start", None, "Inclusive UTC epoch second.", lower_bound=1)
_END = flags.DEFINE_integer("end", None, "Exclusive UTC epoch second.", lower_bound=2)


@dataclass(frozen=True)
class Study:
    folder: Path
    condition: str
    start: int
    end: int


def study(argv: list[str]) -> Study:
    folder, condition, start, end = _FOLDER.value, _CONDITION.value, _START.value, _END.value
    if len(argv) != 1 or None in (folder, condition, start, end):
        raise app.UsageError("supply --folder, --condition, --start and --end")
    assert folder is not None and condition is not None and start is not None and end is not None
    if start >= end:
        raise app.UsageError("--end must be later than --start")
    return Study(Path(folder).resolve(), hex_id(condition, 64), start, end)
