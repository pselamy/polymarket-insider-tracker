"""Check that recording scenes cover exactly the registered stories."""

import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def _story_ids() -> set[str]:
    matrix = json.loads((ROOT / "specs/story-matrix.json").read_text(encoding="utf-8"))
    return {story["id"] for story in matrix["stories"]}


def _recorded_story_ids() -> set[str]:
    mapping = json.loads((ROOT / "docs/recordings/journeys.json").read_text(encoding="utf-8"))
    return {
        story_id
        for journey in mapping["journeys"]
        for scene in journey["scenes"]
        for story_id in scene["story_ids"]
    }


def test_every_registered_story_has_a_scene() -> None:
    # Arrange
    registered = _story_ids()
    recorded = _recorded_story_ids()

    # Act
    missing = registered - recorded

    # Assert
    assert missing == set()


def test_every_scene_story_is_registered() -> None:
    # Arrange
    registered = _story_ids()
    recorded = _recorded_story_ids()

    # Act
    unknown = recorded - registered

    # Assert
    assert unknown == set()
