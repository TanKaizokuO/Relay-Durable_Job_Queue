"""Isolated Redis/PostgreSQL namespace and real worker/reaper OS processes for chaos tests."""

import asyncio
import itertools
import os
import socket
import subprocess
import sys
import tempfile
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from pathlib import Path
from urllib.parse import quote
from uuid import UUID, uuid4

import psycopg
from psycopg import sql
from psycopg_pool import AsyncConnectionPool
from redis.asyncio import Redis

from relay.handlers import ensure_effects_table
from relay.store import PostgresStore

_LOG_TAIL_BYTES = 4000
_EXIT_TIMEOUT_S = 10.0


@dataclass
class ChaosEnv:
    """Per-run namespace: a PostgreSQL schema plus a Redis queue name."""

    redis_url: str
    postgres_dsn: str  # scoped to the run's schema through search_path
    queue: str
    job_ids: list[UUID] = field(default_factory=list)


@asynccontextmanager
async def provision(redis_url: str, postgres_dsn: str) -> AsyncIterator[ChaosEnv]:
    run = uuid4().hex[:12]
    schema = f"chaos_{run}"
    option = quote(f"-c search_path={schema}", safe="")
    scoped = f"{postgres_dsn}{'&' if '?' in postgres_dsn else '?'}options={option}"
    env = ChaosEnv(redis_url, scoped, queue=f"chaos-{run}")
    async with await psycopg.AsyncConnection.connect(postgres_dsn, autocommit=True) as admin:
        await admin.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
        try:
            # Create tables once so concurrently starting processes never race on DDL.
            async with AsyncConnectionPool(scoped, open=False) as pool:
                await PostgresStore(pool).create_schema()
                await ensure_effects_table(pool)
            yield env
        finally:
            await admin.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema)))
            await _purge_redis(env)


async def _purge_redis(env: ChaosEnv) -> None:
    keys = [f"relay:{env.queue}:{name}" for name in ("high", "normal", "low", "scheduled")]
    keys.extend(f"relay:job:{job_id}" for job_id in env.job_ids)
    redis = Redis.from_url(env.redis_url)
    try:
        await redis.delete(*keys)
        await redis.srem("relay:queues", env.queue)
    finally:
        await redis.aclose()


def _free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port: int = probe.getsockname()[1]
        return port


@dataclass
class Child:
    role: str
    consumer: str
    popen: subprocess.Popen[bytes]
    metrics_port: int | None

    async def listening(self) -> bool:
        """True once the worker's metrics server is up, which happens right before it consumes."""
        if self.metrics_port is None or self.popen.poll() is not None:
            return False
        try:
            _, writer = await asyncio.wait_for(
                asyncio.open_connection("127.0.0.1", self.metrics_port), timeout=0.2
            )
        except (OSError, TimeoutError):
            return False
        writer.close()
        await writer.wait_closed()
        return True


class Fleet:
    """Spawns `python -m relay worker|reaper` through the real CLI and env configuration."""

    def __init__(
        self, env: ChaosEnv, *, visibility_ms: int, concurrency: int, handler: str = "effect"
    ) -> None:
        self._env = env
        self._handler = handler
        self._visibility_ms = visibility_ms
        self._concurrency = concurrency
        self._ids = itertools.count(1)
        # Shared by every child process for the fleet's lifetime, so no `with` block.
        self._log = tempfile.NamedTemporaryFile(prefix="relay-chaos-", suffix=".log")  # noqa: SIM115
        self.workers: list[Child] = []
        self.reaper: Child | None = None
        self.scheduler: Child | None = None

    def _spawn(
        self, role: str, *args: str, metrics_port: int | None = None, queue: str | None = None
    ) -> Child:
        consumer = f"{role}-{next(self._ids)}"
        environment = {
            **os.environ,
            "RELAY_REDIS_URL": self._env.redis_url,
            "RELAY_POSTGRES_DSN": self._env.postgres_dsn,
            "RELAY_QUEUE": queue if queue is not None else self._env.queue,
            "RELAY_CONSUMER": consumer,
            "RELAY_VISIBILITY_MS": str(self._visibility_ms),
        }
        popen = subprocess.Popen(
            [sys.executable, "-m", "relay", role, *args],
            env=environment,
            stdout=self._log,
            stderr=subprocess.STDOUT,
        )
        return Child(role, consumer, popen, metrics_port)

    def spawn_worker(self) -> Child:
        port = _free_port()
        child = self._spawn(
            "worker",
            "--handler",
            self._handler,
            "--concurrency",
            str(self._concurrency),
            "--metrics-port",
            str(port),
            metrics_port=port,
        )
        self.workers.append(child)
        return child

    def spawn_reaper(self, *, all_queues: bool = False) -> Child:
        """Start a reaper limited to the run's queue, or with default settings if `all_queues`.

        The default reaper discovers every queue in Redis and ignores RELAY_QUEUE, which is
        set to a different queue here to prove it.
        """
        port = _free_port()
        args = ["--metrics-port", str(port)]
        if not all_queues:
            args += ["--queue", self._env.queue]
        queue = "unrelated" if all_queues else None
        self.reaper = self._spawn("reaper", *args, metrics_port=port, queue=queue)
        return self.reaper

    def spawn_scheduler(self) -> Child:
        """Retries wait in the scheduled set, so jobs that fail need a scheduler to return."""
        self.scheduler = self._spawn("scheduler")
        return self.scheduler

    def kill(self, child: Child) -> None:
        """SIGKILL the process, reap it and forget it; the caller spawns any replacement."""
        child.popen.kill()
        child.popen.wait(timeout=_EXIT_TIMEOUT_S)
        if child is self.reaper:
            self.reaper = None
        else:
            self.workers.remove(child)

    def _children(self) -> list[Child]:
        extra = [child for child in (self.reaper, self.scheduler) if child is not None]
        return [*self.workers, *extra]

    def check_alive(self) -> None:
        """Fail fast when a process we did not kill exits on its own."""
        for child in self._children():
            code = child.popen.poll()
            if code is not None:
                raise AssertionError(f"{child.consumer} exited on its own with code {code}")

    async def wait_listening(self, children: list[Child], deadline: float) -> None:
        while not all(await asyncio.gather(*(child.listening() for child in children))):
            self.check_alive()
            if time.monotonic() > deadline:
                raise AssertionError("workers did not start listening before the deadline")
            await asyncio.sleep(0.1)

    async def listening_workers(self) -> list[Child]:
        flags = await asyncio.gather(*(child.listening() for child in self.workers))
        return [child for child, listening in zip(self.workers, flags, strict=True) if listening]

    def log_tail(self) -> str:
        data = Path(self._log.name).read_bytes()[-_LOG_TAIL_BYTES:]
        return data.decode(errors="replace")

    def close(self) -> None:
        for child in self._children():
            child.popen.kill()
        for child in self._children():
            child.popen.wait(timeout=_EXIT_TIMEOUT_S)
        self._log.close()


@asynccontextmanager
async def running_fleet(
    env: ChaosEnv, *, visibility_ms: int, concurrency: int, handler: str = "effect"
) -> AsyncIterator[Fleet]:
    fleet = Fleet(env, visibility_ms=visibility_ms, concurrency=concurrency, handler=handler)
    try:
        yield fleet
    finally:
        fleet.close()
