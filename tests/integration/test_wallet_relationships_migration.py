"""PostgreSQL schema round trip for the retired relationships table."""

import os
import uuid

import pytest
from scripts.runtime_services import RealMigrationBackend, validate_loopback_database_url
from sqlalchemy import create_engine, inspect
from sqlalchemy.engine import make_url

LOCAL_DATABASE_URL = "postgresql+psycopg://tracker:dev_password@localhost:5432/polymarket_tracker"


def reflected_schema(database_url: str) -> tuple[object, ...]:
    engine = create_engine(database_url)
    try:
        inspector = inspect(engine)
        columns = [
            {**column, "type": str(column["type"])}
            for column in inspector.get_columns("wallet_relationships")
        ]
        return (
            columns,
            inspector.get_pk_constraint("wallet_relationships"),
            inspector.get_unique_constraints("wallet_relationships"),
            inspector.get_indexes("wallet_relationships"),
            inspector.get_foreign_keys("wallet_relationships"),
            inspector.get_check_constraints("wallet_relationships"),
        )
    finally:
        engine.dispose()


def table_exists(database_url: str) -> bool:
    engine = create_engine(database_url)
    try:
        return inspect(engine).has_table("wallet_relationships")
    finally:
        engine.dispose()


@pytest.mark.integration
def test_wallet_relationships_migration_round_trip() -> None:
    # Arrange
    if os.environ.get("RUN_SERVICE_TESTS") != "1":
        pytest.skip("set RUN_SERVICE_TESTS=1 with the documented local services")
    database_url = validate_loopback_database_url(
        os.environ.get("DATABASE_URL", LOCAL_DATABASE_URL)
    )
    backend = RealMigrationBackend(database_url)
    database_name = f"pit_relationships_{uuid.uuid4().hex}"
    temporary_url = (
        make_url(database_url).set(database=database_name).render_as_string(hide_password=False)
    )
    backend.create_database(database_name)
    try:
        backend.run_alembic(temporary_url, "upgrade", "004_terminal_errors")
        before = reflected_schema(temporary_url)

        # Act
        backend.run_alembic(temporary_url, "upgrade", "head")
        exists_after_upgrade = table_exists(temporary_url)
        backend.run_alembic(temporary_url, "downgrade", "004_terminal_errors")
        after = reflected_schema(temporary_url)
    finally:
        backend.drop_database(database_name)

    # Assert
    assert (exists_after_upgrade, after) == (False, before)
