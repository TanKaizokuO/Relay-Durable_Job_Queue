"""Schema migrations: upgrading a v0.1.0 database, repeat runs and concurrent starts."""

import asyncio
from collections.abc import AsyncIterator
from typing import Any
from uuid import uuid4

import psycopg
import pytest
import pytest_asyncio
from conftest import Services
from psycopg import AsyncConnection, sql
from psycopg_pool import AsyncConnectionPool

from relay import store as store_module
from relay.jobs import Job
from relay.store import PostgresStore

pytestmark = pytest.mark.integration

# Copied from the create_schema of v0.1.0, which recorded no version.
_V0_1_0 = (
    "CREATE TABLE completions (job_id uuid PRIMARY KEY, worker text, "
    "completed_at timestamptz NOT NULL DEFAULT now())",
    "CREATE TABLE dead_letters (job_id uuid PRIMARY KEY, job jsonb NOT NULL, "
    "error text NOT NULL, failed_at timestamptz NOT NULL DEFAULT now(), "
    "replayed_at timestamptz)",
)

_Pool = AsyncConnectionPool[AsyncConnection[Any]]


@pytest_asyncio.fixture
async def pool(services: Services) -> AsyncIterator[_Pool]:
    """A pool scoped to its own empty PostgreSQL schema."""
    schema = f"test_migrations_{uuid4().hex}"
    name = sql.Identifier(schema)
    async with await psycopg.AsyncConnection.connect(
        services.postgres_dsn, autocommit=True
    ) as admin:
        await admin.execute(sql.SQL("CREATE SCHEMA {}").format(name))
        try:
            async with AsyncConnectionPool(
                services.postgres_dsn,
                kwargs={"options": f"-c search_path={schema}"},
                open=False,
            ) as scoped:
                yield scoped
        finally:
            await admin.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(name))


async def _versions(pool: _Pool) -> list[int]:
    async with pool.connection() as connection:
        cursor = await connection.execute("SELECT version FROM relay_migrations ORDER BY version")
        return [row[0] for row in await cursor.fetchall()]


async def test_v0_1_0_database_is_adopted_with_its_rows_and_can_rerun(pool: _Pool) -> None:
    job = Job(payload={"kept": True})
    async with pool.connection() as connection:
        for statement in _V0_1_0:
            await connection.execute(statement)
        await connection.execute("INSERT INTO completions (job_id) VALUES (%s)", (job.id,))
    store = PostgresStore(pool)
    await store.add(job, "failed before the upgrade")

    await store.create_schema()
    await store.create_schema()

    assert await _versions(pool) == list(range(1, len(store_module.MIGRATIONS) + 1))
    assert await store.is_complete(job)
    letter = await store.get(job.id)
    assert letter is not None
    assert letter.job == job


async def test_a_new_migration_is_applied_once(
    pool: _Pool, monkeypatch: pytest.MonkeyPatch
) -> None:
    store = PostgresStore(pool)
    await store.create_schema()
    released = store_module.MIGRATIONS
    # Without IF NOT EXISTS, so applying it a second time would fail.
    added = ("ALTER TABLE completions ADD COLUMN note text",)
    monkeypatch.setattr(store_module, "MIGRATIONS", (*released, added))

    await store.create_schema()
    await store.create_schema()

    assert await _versions(pool) == list(range(1, len(released) + 2))
    async with pool.connection() as connection:
        await connection.execute("SELECT note FROM completions")


async def test_processes_starting_together_migrate_once(pool: _Pool) -> None:
    store = PostgresStore(pool)
    await asyncio.gather(*(store.create_schema() for _ in range(8)))
    assert await _versions(pool) == list(range(1, len(store_module.MIGRATIONS) + 1))
