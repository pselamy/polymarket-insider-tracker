"""Packaging, console-script entry-point, MIT metadata, and lockfile tests (#285)."""

from __future__ import annotations

import contextlib
import importlib.metadata
import io
import os
import subprocess
import sys
import tempfile
import tomllib
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import TypeGuard

from hypothesis import given, settings
from hypothesis import strategies as st

from polymarket_insider_tracker import __version__
from polymarket_insider_tracker.__main__ import EXIT_CONFIG_ERROR
from polymarket_insider_tracker.__main__ import main as cli_main

REPO_ROOT = Path(__file__).resolve().parents[1]
PYPROJECT_PATH = REPO_ROOT / "pyproject.toml"
UV_LOCK_PATH = REPO_ROOT / "uv.lock"
SCRIPT_NAME = "polymarket-insider-tracker"
EXPECTED_ENTRY_POINT = "polymarket_insider_tracker.__main__:main"
EXPECTED_ABSL_VERSION = "2.5.1"
STANDALONE_SCRIPTS = (
    "scripts/runtime_services.py",
    "scripts/trades_smoke.py",
    "scripts/verify.py",
)

SUBCOMMAND_TOKENS: st.SearchStrategy[str] = st.from_regex(r"[a-z][a-z0-9-]{0,12}", fullmatch=True)
UNKNOWN_FLAG_TOKENS: st.SearchStrategy[str] = st.from_regex(r"--x-[a-z0-9]{1,10}", fullmatch=True)
PARITY_ARGVS: st.SearchStrategy[tuple[str, ...]] = st.one_of(
    st.just(("--version",)),
    st.just(("--help",)),
    st.just(("-h",)),
    SUBCOMMAND_TOKENS.map(lambda token: (token,)),
    UNKNOWN_FLAG_TOKENS.map(lambda flag: (flag,)),
)


def _is_object_dict(value: object) -> TypeGuard[dict[object, object]]:
    return isinstance(value, dict)


def _is_str_dict(value: object) -> TypeGuard[dict[str, object]]:
    return _is_object_dict(value) and all(isinstance(key, str) for key in value)


def _is_object_list(value: object) -> TypeGuard[list[object]]:
    return isinstance(value, list)


def _load_toml_table(path: Path) -> dict[str, object]:
    loaded: object = tomllib.loads(path.read_text(encoding="utf-8"))
    if not _is_str_dict(loaded):
        raise TypeError(f"{path} did not parse to a TOML table")
    return loaded


def _nested_table(table: dict[str, object], key: str) -> dict[str, object]:
    child = table.get(key)
    if not _is_str_dict(child):
        raise TypeError(f"Expected table for {key!r}")
    return child


def _str_list(table: dict[str, object], key: str) -> list[str]:
    raw = table.get(key)
    if not _is_object_list(raw) or not all(isinstance(item, str) for item in raw):
        raise TypeError(f"Expected string list for {key!r}")
    return [item for item in raw if isinstance(item, str)]


def _console_script_path() -> Path:
    return Path(sys.executable).parent / SCRIPT_NAME


def _isolated_env() -> dict[str, str]:
    env: dict[str, str] = {"COLUMNS": "80", "PYTHONUTF8": "1"}
    if "PATH" in os.environ:
        env["PATH"] = os.environ["PATH"]
    return env


def _run_raw(command: Sequence[str], cwd: Path) -> tuple[int, bytes, bytes]:
    completed = subprocess.run(
        command,
        cwd=cwd,
        env=_isolated_env(),
        capture_output=True,
        check=False,
        timeout=30,
    )
    return completed.returncode, completed.stdout, completed.stderr


def _run_console_script(argv: Sequence[str], cwd: Path) -> tuple[int, bytes, bytes]:
    return _run_raw([str(_console_script_path()), *argv], cwd)


def _run_module_cli(argv: Sequence[str], cwd: Path) -> tuple[int, bytes, bytes]:
    return _run_raw([sys.executable, "-m", "polymarket_insider_tracker", *argv], cwd)


def _invoke_main_exit_code(entry_callable: Callable[[list[str]], object], argv: list[str]) -> int:
    buffer = io.StringIO()
    with contextlib.redirect_stdout(buffer), contextlib.redirect_stderr(buffer):
        try:
            entry_callable(argv)
        except SystemExit as exc:
            return exc.code if isinstance(exc.code, int) else 1
    return 0


def _console_entry_points() -> list[importlib.metadata.EntryPoint]:
    distribution = importlib.metadata.distribution(SCRIPT_NAME)
    return [
        entry_point
        for entry_point in distribution.entry_points
        if entry_point.group == "console_scripts" and entry_point.name == SCRIPT_NAME
    ]


def _locked_versions(package_name: str) -> list[str]:
    lock_data = _load_toml_table(UV_LOCK_PATH)
    packages = lock_data.get("package")
    if not _is_object_list(packages):
        raise TypeError("uv.lock package table missing")
    return [
        version
        for entry in packages
        if _is_str_dict(entry)
        and entry.get("name") == package_name
        and isinstance(version := entry.get("version"), str)
    ]


def test_installed_console_script_exists_as_executable_file() -> None:
    # Arrange
    script_path = _console_script_path()

    # Act
    is_runnable = script_path.is_file() and os.access(script_path, os.X_OK)

    # Assert
    assert is_runnable is True


def test_installed_console_script_entry_point_targets_package_main() -> None:
    # Arrange
    entry_points = _console_entry_points()

    # Act
    targets = [entry_point.value for entry_point in entry_points]

    # Assert
    assert targets == [EXPECTED_ENTRY_POINT]


def test_installed_console_script_loads_the_same_main_callable() -> None:
    # Arrange
    entry_point = _console_entry_points()[0]

    # Act
    loaded_callable: object = entry_point.load()

    # Assert
    assert loaded_callable is cli_main


def test_pyproject_exposes_only_the_flat_console_script_entry_point() -> None:
    # Arrange
    project = _nested_table(_load_toml_table(PYPROJECT_PATH), "project")

    # Act
    scripts = _nested_table(project, "scripts")

    # Assert
    assert scripts == {SCRIPT_NAME: EXPECTED_ENTRY_POINT}


def test_operational_scripts_remain_standalone_repository_files() -> None:
    # Arrange
    paths = [REPO_ROOT / relative_path for relative_path in STANDALONE_SCRIPTS]

    # Act
    all_exist = all(path.is_file() for path in paths)

    # Assert
    assert all_exist is True


def test_console_script_and_module_version_produce_identical_bytes_and_exit_code(
    tmp_path: Path,
) -> None:
    # Arrange
    argv = ("--version",)

    # Act
    script_outcome = _run_console_script(argv, tmp_path)
    module_outcome = _run_module_cli(argv, tmp_path)

    # Assert
    assert script_outcome == module_outcome


def test_console_script_version_outputs_exact_bytes_and_exits_zero(tmp_path: Path) -> None:
    # Arrange
    expected = (0, f"{SCRIPT_NAME} {__version__}\n".encode(), b"")

    # Act
    actual = _run_console_script(("--version",), tmp_path)

    # Assert
    assert actual == expected


@given(argv=PARITY_ARGVS)
@settings(max_examples=6, derandomize=True, deadline=None)
def test_console_script_and_module_match_bytes_and_exit_code_across_invocations(
    argv: tuple[str, ...],
) -> None:
    # Arrange
    with tempfile.TemporaryDirectory() as temp_dir:
        cwd = Path(temp_dir)

        # Act
        script_outcome = _run_console_script(argv, cwd)
        module_outcome = _run_module_cli(argv, cwd)

    # Assert
    assert script_outcome == module_outcome


@given(subcommand=SUBCOMMAND_TOKENS)
@settings(max_examples=50, derandomize=True, deadline=None)
def test_console_script_entry_point_rejects_arbitrary_subcommands(subcommand: str) -> None:
    # Arrange
    argv = [subcommand]

    # Act
    exit_code = _invoke_main_exit_code(cli_main, argv)

    # Assert
    assert exit_code == EXIT_CONFIG_ERROR


def test_pyproject_declares_mit_license_expression() -> None:
    # Arrange
    project = _nested_table(_load_toml_table(PYPROJECT_PATH), "project")

    # Act
    license_expression = project.get("license")

    # Assert
    assert license_expression == "MIT"


def test_pyproject_declares_root_license_file() -> None:
    # Arrange
    project = _nested_table(_load_toml_table(PYPROJECT_PATH), "project")

    # Act
    license_files = _str_list(project, "license-files")

    # Assert
    assert license_files == ["LICENSE"]


def test_pyproject_requires_pep639_capable_setuptools() -> None:
    # Arrange
    build_system = _nested_table(_load_toml_table(PYPROJECT_PATH), "build-system")

    # Act
    requires = _str_list(build_system, "requires")

    # Assert
    assert requires == ["setuptools>=77.0.3"]


def test_installed_distribution_metadata_declares_mit_license_expression() -> None:
    # Arrange
    distribution = importlib.metadata.distribution(SCRIPT_NAME)

    # Act
    license_expression = distribution.metadata["License-Expression"]

    # Assert
    assert license_expression == "MIT"


def test_installed_distribution_metadata_lists_root_license_file() -> None:
    # Arrange
    distribution = importlib.metadata.distribution(SCRIPT_NAME)

    # Act
    license_files = distribution.metadata.get_all("License-File")

    # Assert
    assert license_files == ["LICENSE"]


def test_pyproject_pins_exact_absl_py_version() -> None:
    # Arrange
    project = _nested_table(_load_toml_table(PYPROJECT_PATH), "project")

    # Act
    absl_specs = [spec for spec in _str_list(project, "dependencies") if spec.startswith("absl-py")]

    # Assert
    assert absl_specs == [f"absl-py=={EXPECTED_ABSL_VERSION}"]


def test_uv_lock_pins_exact_absl_py_version() -> None:
    # Arrange
    package_name = "absl-py"

    # Act
    versions = _locked_versions(package_name)

    # Assert
    assert versions == [EXPECTED_ABSL_VERSION]


def test_installed_absl_py_version_matches_exact_pin() -> None:
    # Arrange
    package_name = "absl-py"

    # Act
    installed_version = importlib.metadata.version(package_name)

    # Assert
    assert installed_version == EXPECTED_ABSL_VERSION
