"""PostgreSQL completion and dead-letter storage.

Only effects written through :func:`current_tx` share the completion transaction;
external side effects cannot be made atomic by this store.
"""

from collections.abc import Awaitable, Callable
from contextvars import ContextVar
from datetime import datetime
from typing import Any, LiteralString
from uuid import UUID

import psycopg
from psycopg import AsyncConnection
from psycopg.types.json import Jsonb
from psycopg_pool import AsyncConnectionPool

from relay.jobs import Job
from relay.ports import DeadLetter
from relay.resilience import InfrastructureError, is_transient

_transaction: ContextVar[AsyncConnection[Any]] = ContextVar("relay_transaction")

# Concurrent `CREATE TABLE IF NOT EXISTS` can still collide on the table's row type, so
# every process that creates tables takes this transaction-scoped advisory lock first.
SCHEMA_LOCK_KEY = 7_204_001

# Schema changes in order; a migration's version is its position, starting at 1. Append
# new ones and never edit a released one. All pending migrations run in one transaction,
# so none may use a statement PostgreSQL forbids there (CREATE INDEX CONCURRENTLY).
MIGRATIONS: tuple[tuple[LiteralString, ...], ...] = (
    # 1: the v0.1.0 tables. IF NOT EXISTS adopts a database that already has them.
    (
        """
        CREATE TABLE IF NOT EXISTS completions (
            job_id uuid PRIMARY KEY,
            worker text,
            completed_at timestamptz NOT NULL DEFAULT now()
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS dead_letters (
            job_id uuid PRIMARY KEY,
            job jsonb NOT NULL,
            error text NOT NULL,
            failed_at timestamptz NOT NULL DEFAULT now(),
            replayed_at timestamptz
        )
        """,
    ),
)


def current_tx() -> AsyncConnection[Any]:
    """Return the connection for the current effect, or raise LookupError."""
    return _transaction.get()


class PostgresStore:
    def __init__(self, pool: AsyncConnectionPool[AsyncConnection[Any]]) -> None:
        self.pool = pool

    async def create_schema(self) -> None:
        """Create the schema, or upgrade it by applying the migrations not yet recorded.

        Safe to run again and from several processes at once.
        """
        async with self.pool.connection() as connection, connection.transaction():
            await connection.execute("SELECT pg_advisory_xact_lock(%s)", (SCHEMA_LOCK_KEY,))
            await connection.execute(
                """
                CREATE TABLE IF NOT EXISTS relay_migrations (
                    version integer PRIMARY KEY,
                    applied_at timestamptz NOT NULL DEFAULT now()
                )
                """
            )
            cursor = await connection.execute("SELECT version FROM relay_migrations")
            applied = {row[0] for row in await cursor.fetchall()}
            for version, statements in enumerate(MIGRATIONS, start=1):
                if version in applied:
                    continue
                for statement in statements:
                    await connection.execute(statement)
                await connection.execute(
                    "INSERT INTO relay_migrations (version) VALUES (%s)", (version,)
                )

    async def execute_once(self, job: Job, effect: Callable[[], Awaitable[None]]) -> bool:
        """Run the effect and record completion in one transaction.

        An error the effect raises propagates unchanged, unless it is a database error
        on the effect's own connection and that connection is gone: then PostgreSQL
        failed, not the effect, and ``InfrastructureError`` is raised. Any other
        transient error (no connection, a lost commit) is PostgreSQL's too.
        """
        effect_error: Exception | None = None
        try:
            async with self.pool.connection() as connection, connection.transaction():
                cursor = await connection.execute(
                    "INSERT INTO completions (job_id) VALUES (%s) "
                    "ON CONFLICT (job_id) DO NOTHING RETURNING job_id",
                    (job.id,),
                )
                if await cursor.fetchone() is None:
                    return False
                token = _transaction.set(connection)
                try:
                    await effect()
                except Exception as exc:
                    effect_error = exc
                    if isinstance(exc, psycopg.Error) and (connection.closed or connection.broken):
                        raise InfrastructureError("lost the connection during the effect") from exc
                    raise
                finally:
                    _transaction.reset(token)
                return True
        except InfrastructureError:
            raise
        except Exception as exc:
            if exc is not effect_error and is_transient(exc):
                raise InfrastructureError("completion store unavailable") from exc
            raise

    async def is_complete(self, job: Job) -> bool:
        try:
            async with self.pool.connection() as connection:
                cursor = await connection.execute(
                    "SELECT 1 FROM completions WHERE job_id = %s", (job.id,)
                )
                return await cursor.fetchone() is not None
        except Exception as exc:
            if is_transient(exc):
                raise InfrastructureError("completion store unavailable") from exc
            raise

    async def add(self, job: Job, error: str) -> None:
        async with self.pool.connection() as connection:
            await connection.execute(
                "INSERT INTO dead_letters (job_id, job, error) VALUES (%s, %s, %s) "
                "ON CONFLICT (job_id) DO NOTHING",
                (job.id, Jsonb(job.model_dump(mode="json")), error),
            )

    async def get(self, job_id: UUID) -> DeadLetter | None:
        async with self.pool.connection() as connection:
            cursor = await connection.execute(
                "SELECT job, error, failed_at, replayed_at FROM dead_letters WHERE job_id = %s",
                (job_id,),
            )
            row = await cursor.fetchone()
        return _dead_letter(row) if row is not None else None

    async def list(self, limit: int = 100) -> list[DeadLetter]:
        async with self.pool.connection() as connection:
            cursor = await connection.execute(
                "SELECT job, error, failed_at, replayed_at FROM dead_letters "
                "ORDER BY failed_at DESC, job_id LIMIT %s",
                (limit,),
            )
            rows = await cursor.fetchall()
        return [_dead_letter(row) for row in rows]

    async def mark_replayed(self, job_id: UUID) -> bool:
        async with self.pool.connection() as connection:
            cursor = await connection.execute(
                "UPDATE dead_letters SET replayed_at = now() "
                "WHERE job_id = %s AND replayed_at IS NULL RETURNING job_id",
                (job_id,),
            )
            return await cursor.fetchone() is not None


def _dead_letter(row: tuple[Any, ...]) -> DeadLetter:
    job, error, failed_at, replayed_at = row
    assert isinstance(failed_at, datetime)
    assert replayed_at is None or isinstance(replayed_at, datetime)
    return DeadLetter(
        job=Job.model_validate(job),
        error=error,
        failed_at=failed_at.timestamp(),
        replayed_at=replayed_at.timestamp() if replayed_at is not None else None,
    )
