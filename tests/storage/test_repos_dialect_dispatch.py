"""Upserts choose their INSERT by the session dialect and never mask database errors.

Regression for PR #258: on PostgreSQL a failed upsert (``relation "wallet_profiles" does not
exist``) used to be caught by ``except Exception`` and retried as a SQLite statement, which
then failed to compile on PostgreSQL with ``AttributeError: 'OnConflictDoUpdate' object has
no attribute 'constraint_target'`` and hid the real relation name from the warning log.
"""

from __future__ import annotations

from collections.abc import AsyncGenerator, Awaitable, Callable
from datetime import UTC, datetime
from decimal import Decimal

import pytest
from sqlalchemy import event
from sqlalchemy.dialects.postgresql import Insert as PostgresInsert
from sqlalchemy.dialects.sqlite import Insert as SqliteInsert
from sqlalchemy.exc import ProgrammingError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.orm import ORMExecuteState
from sqlalchemy.sql.base import Executable

from polymarket_insider_tracker.storage.models import Base
from polymarket_insider_tracker.storage.repos import (
    RelationshipRepository,
    WalletProfileDTO,
    WalletRelationshipDTO,
    WalletRepository,
)

# Never contacted: the ORM execute hook below fails every statement before a connection opens.
UNREACHABLE_POSTGRES_URL = "postgresql+psycopg://nobody:unused@127.0.0.1:9/unreachable"

WALLET = WalletProfileDTO(
    address="0x1234567890ABCDEF1234567890ABCDEF12345678",
    nonce=1,
    first_seen_at=datetime(2026, 1, 1, tzinfo=UTC),
    is_fresh=True,
    matic_balance=Decimal("1"),
    usdc_balance=Decimal("2"),
    analyzed_at=datetime(2026, 1, 2, tzinfo=UTC),
)
RELATIONSHIP = WalletRelationshipDTO(
    wallet_a="0x" + "a" * 40,
    wallet_b="0x" + "b" * 40,
    relationship_type="funded_by",
    confidence=Decimal("0.9"),
)

Upsert = Callable[[AsyncSession], Awaitable[object]]


async def upsert_wallet(session: AsyncSession) -> object:
    return await WalletRepository(session).upsert(WALLET)


async def upsert_relationship(session: AsyncSession) -> object:
    return await RelationshipRepository(session).upsert(RELATIONSHIP)


# Each upsert and the PostgreSQL relation its statement targets.
UPSERTS: dict[str, tuple[Upsert, str]] = {
    "wallet_profiles": (upsert_wallet, "wallet_profiles"),
    "wallet_relationships": (upsert_relationship, "wallet_relationships"),
}


class UndefinedRelation(Exception):
    """DBAPI-level stand-in for psycopg's ``UndefinedTable``."""


class RecordingSession:
    """Collects every ORM statement a session executes."""

    def __init__(self, session: AsyncSession) -> None:
        self.statements: list[Executable] = []
        event.listen(session.sync_session, "do_orm_execute", self.record)

    def record(self, state: ORMExecuteState) -> None:
        self.statements.append(state.statement)

    def insert_dialects(self) -> list[str]:
        """Dialect of each upsert INSERT executed, in order."""
        return [label for s in self.statements if (label := insert_dialect(s))]


def insert_dialect(statement: Executable) -> str:
    if isinstance(statement, PostgresInsert):
        return "postgresql"
    if isinstance(statement, SqliteInsert):
        return "sqlite"
    return ""


@pytest.fixture
async def postgres_session() -> AsyncGenerator[AsyncSession, None]:
    """A PostgreSQL-dialect session whose every statement fails like a dropped table."""
    engine = create_async_engine(UNREACHABLE_POSTGRES_URL)
    async with async_sessionmaker(bind=engine)() as session:
        yield session
    await engine.dispose()


@pytest.fixture
async def sqlite_session() -> AsyncGenerator[AsyncSession, None]:
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    async with async_sessionmaker(bind=engine)() as session:
        yield session
    await engine.dispose()


def fail_as_missing_relation(session: AsyncSession, relation: str) -> RecordingSession:
    """Fail each statement with the error PostgreSQL raises for a dropped table."""
    recorder = RecordingSession(session)

    def reject(state: ORMExecuteState) -> None:
        message = f'relation "{relation}" does not exist'
        raise ProgrammingError(str(state.statement), {}, UndefinedRelation(message))

    event.listen(session.sync_session, "do_orm_execute", reject)
    return recorder


@pytest.mark.parametrize("name", sorted(UPSERTS))
async def test_postgresql_upsert_error_propagates_untouched(
    postgres_session: AsyncSession, name: str
) -> None:
    upsert, relation = UPSERTS[name]
    recorder = fail_as_missing_relation(postgres_session, relation)

    with pytest.raises(ProgrammingError) as raised:
        await upsert(postgres_session)

    assert f'relation "{relation}" does not exist' in str(raised.value)
    assert isinstance(raised.value.orig, UndefinedRelation)
    assert recorder.insert_dialects() == ["postgresql"]


@pytest.mark.parametrize("name", sorted(UPSERTS))
async def test_sqlite_upsert_uses_only_the_sqlite_statement(
    sqlite_session: AsyncSession, name: str
) -> None:
    upsert, _ = UPSERTS[name]
    recorder = RecordingSession(sqlite_session)

    await upsert(sqlite_session)
    await upsert(sqlite_session)
    await sqlite_session.commit()

    assert recorder.insert_dialects() == ["sqlite", "sqlite"]
