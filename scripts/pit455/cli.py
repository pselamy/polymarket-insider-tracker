"""Shared flags for the two issue #455 research commands."""

from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

from absl import flags

from scripts.pit455.pages import hex_id


@dataclass(frozen=True)
class Study:
    folder: Path
    condition: str
    start: int
    end: int


@dataclass(frozen=True)
class StudyFlags:
    folder: flags.FlagHolder[str | None]
    condition: flags.FlagHolder[str | None]
    start: flags.FlagHolder[int | None]
    end: flags.FlagHolder[int | None]

    @classmethod
    def define(cls) -> "StudyFlags":
        return cls(
            flags.DEFINE_string("folder", None, "Local capture directory."),
            flags.DEFINE_string("condition", None, "Market condition ID (0x hex)."),
            flags.DEFINE_integer("start", None, "Inclusive UTC epoch second.", lower_bound=1),
            flags.DEFINE_integer("end", None, "Exclusive UTC epoch second.", lower_bound=2),
        )

    def study(self, argv: list[str]) -> Study:
        folder, condition, start, end = (
            self.folder.value,
            self.condition.value,
            self.start.value,
            self.end.value,
        )
        if len(argv) != 1 or None in (folder, condition, start, end):
            raise ValueError("supply --folder, --condition, --start and --end")
        assert (
            folder is not None and condition is not None and start is not None and end is not None
        )
        if start >= end:
            raise ValueError("--end must be later than --start")
        return Study(Path(folder).resolve(), hex_id(condition, 64), start, end)


def run(settings: StudyFlags, command: Callable[[Study], None]) -> None:
    # absl.app initializes logging. Import it only in the actual command process.
    from absl import app

    def invoke(argv: list[str]) -> None:
        try:
            command(settings.study(argv))
        except ValueError as exc:
            raise app.UsageError(str(exc)) from None

    app.run(invoke)
