import asyncio
import math
import os
import random
import socket
from typing import Any

from psycopg import AsyncConnection
from psycopg_pool import AsyncConnectionPool

from relay.jobs import Job
from relay.store import SCHEMA_LOCK_KEY, current_tx
from relay.worker import Handler


async def noop_handler(job: Job) -> None:
    pass


def make_delay_handler(ms: float, max_ms: float | None = None) -> Handler:
    """Await `ms` milliseconds, or a uniformly random time from `ms` to `max_ms`."""
    high = ms if max_ms is None else max_ms
    if not (math.isfinite(ms) and math.isfinite(high) and 0 <= ms <= high):
        raise ValueError("delay must be a finite, non-negative number of milliseconds or range")

    async def delay_handler(job: Job) -> None:
        await asyncio.sleep(random.uniform(ms, high) / 1000)

    return delay_handler


async def ensure_effects_table(pool: AsyncConnectionPool[AsyncConnection[Any]]) -> None:
    async with pool.connection() as connection, connection.transaction():
        await connection.execute("SELECT pg_advisory_xact_lock(%s)", (SCHEMA_LOCK_KEY,))
        await connection.execute(
            "CREATE TABLE IF NOT EXISTS effects ("
            "job_id uuid PRIMARY KEY, worker text NOT NULL, "
            "created_at timestamptz NOT NULL DEFAULT now())"
        )


async def effect_handler(job: Job) -> None:
    await current_tx().execute(
        "INSERT INTO effects (job_id, worker) VALUES (%s, %s)",
        (job.id, os.getenv("RELAY_CONSUMER", socket.gethostname())),
    )


def make_slow_effect_handler(ms: float) -> Handler:
    """Hold the job for `ms`, then record its effect; a job with `poison` in its payload fails."""
    delay = make_delay_handler(ms)

    async def slow_effect_handler(job: Job) -> None:
        if job.payload.get("poison"):
            raise RuntimeError("poison job")
        await delay(job)
        await effect_handler(job)

    return slow_effect_handler


def get_handler(spec: str) -> Handler:
    if spec == "noop":
        return noop_handler
    if spec == "effect":
        return effect_handler
    if spec.startswith("effect:"):
        try:
            return make_slow_effect_handler(float(spec.removeprefix("effect:")))
        except ValueError as exc:
            raise ValueError(f"invalid handler specification: {spec}") from exc
    if spec.startswith("delay:"):
        try:
            low, dash, high = spec.removeprefix("delay:").partition("-")
            return make_delay_handler(float(low), float(high) if dash else None)
        except ValueError as exc:
            raise ValueError(f"invalid handler specification: {spec}") from exc
    raise ValueError(f"invalid handler specification: {spec}")
