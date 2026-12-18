"""Exercise the complete Alembic downgrade path in a disposable PostgreSQL database."""

import os
import uuid

import pytest
from scripts.runtime_services import RealMigrationBackend, validate_loopback_database_url
from sqlalchemy import create_engine, inspect
from sqlalchemy.engine import make_url

LOCAL_DATABASE_URL = "postgresql+psycopg://tracker:dev_password@localhost:5432/polymarket_tracker"


def reflected_schema(database_url: str) -> dict[str, tuple[object, ...]]:
    engine = create_engine(database_url)
    try:
        inspector = inspect(engine)
        return {
            table: (
                [
                    {**column, "type": str(column["type"])}
                    for column in inspector.get_columns(table)
                ],
                inspector.get_pk_constraint(table),
                inspector.get_unique_constraints(table),
                inspector.get_indexes(table),
                inspector.get_foreign_keys(table),
                inspector.get_check_constraints(table),
            )
            for table in inspector.get_table_names()
            if table != "alembic_version"
        }
    finally:
        engine.dispose()


@pytest.mark.integration
def test_whole_schema_migration_round_trip() -> None:
    # Arrange
    if os.environ.get("RUN_SERVICE_TESTS") != "1":
        pytest.skip("set RUN_SERVICE_TESTS=1 with the documented local services")
    database_url = validate_loopback_database_url(
        os.environ.get("DATABASE_URL", LOCAL_DATABASE_URL)
    )
    backend = RealMigrationBackend(database_url)
    database_name = f"pit_schema_{uuid.uuid4().hex}"
    temporary_url = (
        make_url(database_url).set(database=database_name).render_as_string(hide_password=False)
    )
    backend.create_database(database_name)
    try:
        backend.run_alembic(temporary_url, "upgrade", "head")
        before = reflected_schema(temporary_url)

        # Act
        backend.run_alembic(temporary_url, "downgrade", "base")
        at_base = reflected_schema(temporary_url)
        backend.run_alembic(temporary_url, "upgrade", "head")
        after = reflected_schema(temporary_url)
    finally:
        backend.drop_database(database_name)

    # Assert
    assert (bool(before), at_base, after) == (True, {}, before)
