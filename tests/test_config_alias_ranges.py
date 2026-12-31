"""Exercise environment aliases against their numeric settings ranges."""

from __future__ import annotations

import math
from dataclasses import dataclass
from pathlib import Path

import pytest
from hypothesis import given
from hypothesis import strategies as st
from pydantic import AliasChoices, ValidationError
from pydantic.fields import FieldInfo
from pydantic_settings import BaseSettings

from polymarket_insider_tracker.config import Settings


@dataclass(frozen=True)
class Range:
    accepted: tuple[str, ...]
    rejected: tuple[str, ...]
    strategy: st.SearchStrategy[int | float]


RANGES = {
    "trades_poll_interval_seconds": Range(("1", "60"), ("0", "61"), st.integers(1, 60)),
    "trades_recovery_horizon_seconds": Range(("60", "3600"), ("59", "3601"), st.integers(60, 3600)),
    "alert_threshold": Range(
        ("0", "1"),
        (str(math.nextafter(0, -math.inf)), str(math.nextafter(1, math.inf))),
        st.floats(0, 1, allow_nan=False),
    ),
    "dedup_window_seconds": Range(("1",), ("-1", "0"), st.integers(1, 2**53)),
    "fresh_transaction_boundary": Range(
        ("1", str(2**53 - 1)), ("0", str(2**53)), st.integers(1, 2**53 - 1)
    ),
    "size_volume_threshold": Range(
        (str(math.nextafter(0, math.inf)),),
        ("0", str(math.nextafter(0, -math.inf)), "inf", "nan"),
        st.floats(min_value=math.nextafter(0, math.inf), allow_infinity=False, allow_nan=False),
    ),
    "health_port": Range(("1", "65535"), ("0", "65536"), st.integers(1, 65535)),
}


def settings_models() -> list[type[BaseSettings]]:
    nested = [field.annotation for field in Settings.model_fields.values()]
    return [
        Settings,
        *(item for item in nested if isinstance(item, type) and issubclass(item, BaseSettings)),
    ]


def aliases(field: FieldInfo) -> tuple[str, ...]:
    choice = field.validation_alias
    if isinstance(choice, AliasChoices):
        return tuple(item for item in choice.choices if isinstance(item, str))
    if isinstance(choice, str):
        return (choice,)
    return ()


def numeric_fields() -> list[tuple[type[BaseSettings], str, FieldInfo]]:
    return [
        (model, name, field)
        for model in settings_models()
        for name, field in model.model_fields.items()
        if field.annotation in (int, float)
    ]


def clear_model_environment(patch: pytest.MonkeyPatch, model: type[BaseSettings]) -> None:
    for field in model.model_fields.values():
        for key in aliases(field):
            patch.delenv(key, raising=False)


def clear_settings_environment(patch: pytest.MonkeyPatch) -> None:
    for model in settings_models():
        clear_model_environment(patch, model)


def load_value(model: type[BaseSettings], name: str, alias: str, value: str) -> object:
    with pytest.MonkeyPatch.context() as patch:
        clear_settings_environment(patch)
        patch.setenv("DATABASE_URL", "postgresql+psycopg://tracker:password@localhost/tracker")
        patch.setenv(alias, value)
        instance = model(_env_file=None)
        return getattr(instance, name)


@pytest.mark.parametrize("name", [name for _, name, _ in numeric_fields()])
def test_numeric_setting_has_range(name: str) -> None:
    # Arrange / Act
    covered = name in RANGES
    # Assert
    assert covered


@pytest.mark.parametrize("field", [field for _, _, field in numeric_fields()])
def test_numeric_setting_has_alias(field: FieldInfo) -> None:
    # Arrange / Act
    names = aliases(field)
    # Assert
    assert names


def boundary_cases(kind: str) -> list[tuple[type[BaseSettings], str, str, str]]:
    return [
        (model, name, alias, value)
        for model, name, field in numeric_fields()
        for alias in aliases(field)
        for value in getattr(RANGES[name], kind)
    ]


@pytest.mark.parametrize("model,name,alias,value", boundary_cases("accepted"))
def test_numeric_alias_boundary_accepted(
    model: type[BaseSettings], name: str, alias: str, value: str
) -> None:
    # Arrange
    expected = float(value)
    # Act
    result = load_value(model, name, alias, value)
    # Assert
    assert result == expected


@pytest.mark.parametrize("model,name,alias,value", boundary_cases("rejected"))
def test_numeric_alias_outside_range_rejected(
    model: type[BaseSettings], name: str, alias: str, value: str
) -> None:
    # Arrange
    invalid_value = value
    # Act / Assert
    with pytest.raises(ValidationError):
        load_value(model, name, alias, invalid_value)


@pytest.mark.parametrize("model,name,field", numeric_fields())
@given(data=st.data())
def test_numeric_aliases_parse_same_value(
    model: type[BaseSettings], name: str, field: FieldInfo, data: st.DataObject
) -> None:
    # Arrange
    value = str(data.draw(RANGES[name].strategy))
    names = aliases(field)
    # Act
    results = [load_value(model, name, alias, value) for alias in names]
    # Assert
    assert results == [results[0]] * len(names)


def test_multiple_environment_names_have_range_coverage() -> None:
    # Arrange
    models = settings_models()
    # Act
    missing = {
        name
        for model in models
        for name, field in model.model_fields.items()
        if len(aliases(field)) > 1 and name not in RANGES
    }
    # Assert
    assert missing == set()


DOCUMENTED_RANGES = {
    "trades_poll_interval_seconds": "integer 1..60",
    "trades_recovery_horizon_seconds": "integer 60..3600",
    "alert_threshold": "float 0..1 inclusive",
    "dedup_window_seconds": "positive integer",
    "fresh_transaction_boundary": "integer 1..9007199254740991",
    "size_volume_threshold": "finite float > 0",
    "health_port": "integer 1..65535",
}


def numeric_aliases() -> list[tuple[str, str]]:
    return [(name, alias) for _, name, field in numeric_fields() for alias in aliases(field)]


@pytest.mark.parametrize("alias", [alias for _, alias in numeric_aliases()])
def test_configuration_has_one_row_for_numeric_alias(alias: str) -> None:
    # Arrange
    lines = (Path(__file__).resolve().parents[1] / "docs/configuration.md").read_text().splitlines()
    # Act
    rows = [line for line in lines if line.startswith(f"| `{alias}` |")]
    # Assert
    assert len(rows) == 1


@pytest.mark.parametrize("name,alias", numeric_aliases())
def test_configuration_documents_numeric_alias_range(name: str, alias: str) -> None:
    # Arrange
    lines = (Path(__file__).resolve().parents[1] / "docs/configuration.md").read_text().splitlines()
    # Act
    rows = [line for line in lines if line.startswith(f"| `{alias}` |")]
    # Assert
    assert any(f"Accepted range: {DOCUMENTED_RANGES[name]}." in row for row in rows)


@pytest.mark.parametrize("alias", [alias for _, alias in numeric_aliases()])
def test_env_example_has_one_entry_for_numeric_alias(alias: str) -> None:
    # Arrange
    lines = (Path(__file__).resolve().parents[1] / ".env.example").read_text().splitlines()
    # Act
    indices = [index for index, line in enumerate(lines) if line.startswith(f"{alias}=")]
    # Assert
    assert len(indices) == 1


@pytest.mark.parametrize("name,alias", numeric_aliases())
def test_env_example_documents_numeric_alias_range(name: str, alias: str) -> None:
    # Arrange
    lines = (Path(__file__).resolve().parents[1] / ".env.example").read_text().splitlines()
    # Act
    indices = [index for index, line in enumerate(lines) if line.startswith(f"{alias}=")]
    # Assert
    assert any(
        index > 0 and lines[index - 1] == f"# Accepted range: {DOCUMENTED_RANGES[name]}."
        for index in indices
    )
