"""Running the migrations in-process must not silence the application's loggers.

``alembic/env.py`` applies ``alembic.ini``'s logging section. ``logging.config.fileConfig``
disables every already-existing logger by default, so an in-process ``alembic upgrade`` (the
story and PostgreSQL journey fixtures, or any embedding caller) used to turn the pipeline's
``Failed to persist wallet/funding data`` warning into a silent no-op for the rest of the
process. The offline (``--sql``) path runs the same ``env.py`` without a database.
"""

from __future__ import annotations

import io
import logging
from collections.abc import Generator, Iterator
from contextlib import contextmanager
from pathlib import Path

import pytest
from alembic import command
from alembic.config import Config as AlembicConfig

import polymarket_insider_tracker.pipeline

REPOSITORY_ROOT = Path(__file__).parents[1]
APPLICATION_LOGGER = polymarket_insider_tracker.pipeline.logger.name


@contextmanager
def restored_logging() -> Generator[None]:
    """Undo the root handler, root level and logger flags ``fileConfig`` rewrites."""
    root = logging.getLogger()
    handlers, level = list(root.handlers), root.level
    loggers = [
        item
        for item in logging.Logger.manager.loggerDict.values()
        if isinstance(item, logging.Logger)
    ]
    flags = [(item, item.disabled, item.level, item.propagate) for item in loggers]
    try:
        yield
    finally:
        root.handlers[:] = handlers
        root.setLevel(level)
        for item, disabled, item_level, propagate in flags:
            item.disabled, item.propagate = disabled, propagate
            item.setLevel(item_level)


def _offline_upgrade(monkeypatch: pytest.MonkeyPatch) -> str:
    config = AlembicConfig(
        str(REPOSITORY_ROOT / "alembic.ini"), output_buffer=io.StringIO(), stdout=io.StringIO()
    )
    config.set_main_option("script_location", str(REPOSITORY_ROOT / "alembic"))
    monkeypatch.setenv("DATABASE_URL", "postgresql+psycopg://tracker@127.0.0.1:1/offline")
    command.upgrade(config, "head", sql=True)
    buffer = config.output_buffer
    assert isinstance(buffer, io.StringIO)
    return buffer.getvalue()


@pytest.fixture
def offline_migration_script(monkeypatch: pytest.MonkeyPatch) -> Iterator[str]:
    """Migrate during setup, as the story and journey fixtures do, before ``caplog`` attaches.

    ``fileConfig`` also replaces the root handlers, so migrating inside the test body would
    detach pytest's capture handler rather than exercise the application logger.
    """
    with restored_logging():
        yield _offline_upgrade(monkeypatch)


def test_an_in_process_migration_keeps_application_warnings_observable(
    offline_migration_script: str, caplog: pytest.LogCaptureFixture
) -> None:
    with caplog.at_level(logging.WARNING, logger=APPLICATION_LOGGER):
        polymarket_insider_tracker.pipeline.logger.warning("Failed to persist wallet/funding data")

    assert "CREATE TABLE wallet_profiles" in offline_migration_script
    assert logging.getLogger(APPLICATION_LOGGER).disabled is False
    assert [r.getMessage() for r in caplog.records] == ["Failed to persist wallet/funding data"]
