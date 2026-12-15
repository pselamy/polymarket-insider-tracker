"""Alembic migration environment configuration."""

import os
from logging.config import fileConfig

from alembic import context
from sqlalchemy import engine_from_config, pool

from polymarket_insider_tracker.storage.database_url import normalize_database_url
from polymarket_insider_tracker.storage.models import Base

# this is the Alembic Config object
config = context.config

# Interpret the config file for Python logging. Keep loggers that already exist enabled:
# fileConfig's default disables them, which silences the application's warnings for the rest
# of the process whenever migrations run in-process (an embedding caller or a test fixture).
if config.config_file_name is not None:
    fileConfig(config.config_file_name, disable_existing_loggers=False)

# Target metadata for 'autogenerate' support
target_metadata = Base.metadata

# DATABASE_URL is the sole application and migration contract. ConfigParser uses percent
# interpolation, so escaped percent signs preserve encoded URL values.
raw_database_url = os.environ.get("DATABASE_URL")
if raw_database_url is None:
    raise RuntimeError("DATABASE_URL is required for Alembic migrations")
database_url = normalize_database_url(raw_database_url)
config.set_main_option("sqlalchemy.url", database_url.replace("%", "%%"))


def run_migrations_offline() -> None:
    """Run migrations in 'offline' mode.

    This configures the context with just a URL and not an Engine,
    though an Engine is acceptable here as well. By skipping the Engine
    creation we don't even need a DBAPI to be available.

    Calls to context.execute() here emit the given string to the
    script output.
    """
    url = config.get_main_option("sqlalchemy.url")
    context.configure(
        url=url,
        target_metadata=target_metadata,
        literal_binds=True,
        dialect_opts={"paramstyle": "named"},
    )

    with context.begin_transaction():
        context.run_migrations()


def run_migrations_online() -> None:
    """Run migrations in 'online' mode.

    In this scenario we need to create an Engine and associate a
    connection with the context.
    """
    connectable = engine_from_config(
        config.get_section(config.config_ini_section, {}),
        prefix="sqlalchemy.",
        poolclass=pool.NullPool,
    )

    with connectable.connect() as connection:
        context.configure(connection=connection, target_metadata=target_metadata)

        with context.begin_transaction():
            context.run_migrations()


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()
