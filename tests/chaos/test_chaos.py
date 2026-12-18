"""Chaos: SIGKILL real workers and the reaper mid-run; nothing is lost, no effect repeats.

Jobs are enqueued in waves. After each wave a random worker is killed while most of that
wave is still queued or prefetched, and a replacement is started. Pass criteria are read
from PostgreSQL (completions and effects) and Redis job state, never from process output.
"""

import asyncio
import os
import random
import time
from collections.abc import AsyncIterator, Awaitable
from dataclasses import dataclass
from typing import Any, LiteralString, cast
from uuid import UUID

import psycopg
import pytest
from chaos_cluster import ChaosEnv, Child, Fleet, provision, running_fleet
from conftest import Services
from redis.asyncio import Redis

from relay.jobs import Job, Priority, Status
from relay.redis_broker import RedisStreamsBroker

pytestmark = pytest.mark.chaos

_GROUP = "relay"
_VISIBILITY_MS = 2000
_WORKER_CONCURRENCY = 4
# A kill fires once this fraction of the newest wave has completed.
_KILL_AFTER_FRACTION = 0.25
_POLL_S = 0.02


@dataclass(frozen=True)
class Summary:
    jobs: int
    worker_kills: int
    reaper_kills: int
    redeliveries: int
    effect_workers: int
    elapsed_s: float
    seed: int

    def line(self) -> str:
        return (
            f"chaos summary: jobs={self.jobs} worker_kills={self.worker_kills} "
            f"reaper_kills={self.reaper_kills} redeliveries={self.redeliveries} "
            f"effect_workers={self.effect_workers} lost=0 duplicate_effects=0 "
            f"elapsed={self.elapsed_s:.1f}s seed={self.seed}"
        )


def _waves(total: int, count: int) -> list[int]:
    base, extra = divmod(total, count)
    return [base + (1 if index < extra else 0) for index in range(count)]


class _Run:
    def __init__(
        self,
        env: ChaosEnv,
        fleet: Fleet,
        redis: Redis,
        db: psycopg.AsyncConnection[Any],
        rng: random.Random,
        deadline: float,
    ) -> None:
        self.env = env
        self.fleet = fleet
        self.redis = redis
        self.broker = RedisStreamsBroker(redis)
        self.db = db
        self.rng = rng
        self.deadline = deadline
        self.stream = f"relay:{env.queue}:{Priority.NORMAL}"
        self.redeliveries = 0
        self.worker_kills = 0
        self.good_ids: list[UUID] = []
        self.poison_ids: list[UUID] = []

    async def enqueue(self, count: int) -> None:
        # max_attempts is far above any plausible kill count so the reaper never dead-letters.
        jobs = [
            Job(queue=self.env.queue, max_attempts=1000, payload={"n": n}) for n in range(count)
        ]
        self.env.job_ids.extend(job.id for job in jobs)
        self.good_ids.extend(job.id for job in jobs)
        await asyncio.gather(*(self.broker.enqueue(job) for job in jobs))

    async def enqueue_poison(self, count: int) -> None:
        """Jobs whose handler always fails; with 3 attempts each must end in the DLQ."""
        jobs = [
            Job(queue=self.env.queue, max_attempts=3, payload={"poison": True})
            for _ in range(count)
        ]
        self.env.job_ids.extend(job.id for job in jobs)
        self.poison_ids.extend(job.id for job in jobs)
        await asyncio.gather(*(self.broker.enqueue(job) for job in jobs))

    async def dead_poison(self) -> list[str]:
        """Problems with the poison jobs once the deadline passes; empty when all are dead."""
        while True:
            views = await asyncio.gather(*(self.broker.get(job_id) for job_id in self.poison_ids))
            cursor = await self.db.execute("SELECT job_id FROM dead_letters")
            dead_rows = {cast(UUID, row[0]) for row in await cursor.fetchall()}
            problems = [
                f"poison job {job_id} is {view.status if view else None}, "
                f"dead-letter row: {job_id in dead_rows}"
                for job_id, view in zip(self.poison_ids, views, strict=True)
                if view is None or view.status is not Status.DEAD or job_id not in dead_rows
            ]
            if not problems or time.monotonic() > self.deadline:
                return problems
            self.fleet.check_alive()
            await asyncio.sleep(0.25)

    async def completed(self) -> int:
        cursor = await self.db.execute("SELECT count(*) FROM completions")
        row = await cursor.fetchone()
        assert row is not None
        return cast(int, row[0])

    async def wait_completed(self, target: int) -> bool:
        """Poll until `target` completion rows exist; False when the deadline passes first."""
        while await self.completed() < target:
            self.fleet.check_alive()
            if time.monotonic() > self.deadline:
                return False
            await asyncio.sleep(_POLL_S)
        return True

    async def pick_victim(self) -> Child | None:
        while time.monotonic() < self.deadline:
            ready = await self.fleet.listening_workers()
            if ready:
                return self.rng.choice(sorted(ready, key=lambda child: child.consumer))
            await asyncio.sleep(_POLL_S)
        return None

    async def kill_worker(self, victim: Child) -> None:
        self.fleet.kill(victim)
        self.worker_kills += 1
        # Deliveries the dead consumer owned stay pending until the reaper reclaims them.
        orphaned = await cast(
            Awaitable[list[dict[str, object]]],
            self.redis.xpending_range(
                self.stream,
                _GROUP,
                min="-",
                max="+",
                count=10_000,
                consumername=victim.consumer,
            ),
        )
        self.redeliveries += len(orphaned)
        self.fleet.spawn_worker()

    def kill_reaper(self, *, all_queues: bool = False) -> None:
        assert self.fleet.reaper is not None
        self.fleet.kill(self.fleet.reaper)
        self.fleet.spawn_reaper(all_queues=all_queues)

    async def unsettled(self) -> list[UUID]:
        """Job ids whose Redis state is not SUCCEEDED once the deadline passes."""
        remaining = list(self.good_ids)
        while True:
            views = await asyncio.gather(*(self.broker.get(job_id) for job_id in remaining))
            remaining = [
                job_id
                for job_id, view in zip(remaining, views, strict=True)
                if view is None or view.status is not Status.SUCCEEDED
            ]
            if not remaining or time.monotonic() > self.deadline:
                return remaining
            self.fleet.check_alive()
            await asyncio.sleep(0.25)

    async def ids(self, query: LiteralString) -> list[UUID]:
        cursor = await self.db.execute(query)
        return [cast(UUID, row[0]) for row in await cursor.fetchall()]

    async def invariants(self, unsettled: list[UUID]) -> list[str]:
        expected = set(self.good_ids)
        completed = await self.ids("SELECT job_id FROM completions")
        effects = await self.ids("SELECT job_id FROM effects")
        pending = await cast(Awaitable[dict[str, int]], self.redis.xpending(self.stream, _GROUP))
        poison = set(self.poison_ids)
        failures = {
            "jobs lost (no completion row)": len(expected - set(completed)),
            "completion rows for unknown jobs": len(set(completed) - expected),
            "duplicate effects": len(effects) - len(set(effects)),
            "jobs completed without an effect": len(expected - set(effects)),
            "effects for unknown jobs": len(set(effects) - expected),
            "effects or completions for poison jobs": len(poison & (set(effects) | set(completed))),
            "jobs not SUCCEEDED in Redis": len(unsettled),
            "deliveries still pending in Redis": pending["pending"],
        }
        return [f"{name}: {count}" for name, count in failures.items() if count]

    async def effect_workers(self) -> int:
        cursor = await self.db.execute("SELECT count(DISTINCT worker) FROM effects")
        row = await cursor.fetchone()
        assert row is not None
        return cast(int, row[0])


async def run_scenario(
    env: ChaosEnv,
    *,
    jobs: int,
    workers: int,
    worker_kills: int,
    reaper_kills: int,
    seed: int,
    deadline_s: float,
    handler: str = "effect",
    poison: int = 0,
    all_queues_reaper: bool = False,
) -> Summary:
    started = time.monotonic()
    redis = Redis.from_url(env.redis_url)
    try:
        async with (
            await psycopg.AsyncConnection.connect(env.postgres_dsn, autocommit=True) as db,
            running_fleet(
                env, visibility_ms=_VISIBILITY_MS, concurrency=_WORKER_CONCURRENCY, handler=handler
            ) as fleet,
        ):
            run = _Run(env, fleet, redis, db, random.Random(seed), started + deadline_s)
            try:
                return await _drive(
                    run,
                    jobs,
                    workers,
                    worker_kills,
                    reaper_kills,
                    seed,
                    started,
                    poison,
                    all_queues_reaper,
                )
            except AssertionError as exc:
                raise AssertionError(
                    f"{exc}\nseed={seed}\nchild output tail:\n{fleet.log_tail()}"
                ) from exc
    finally:
        await redis.aclose()


async def _drive(
    run: _Run,
    jobs: int,
    workers: int,
    worker_kills: int,
    reaper_kills: int,
    seed: int,
    started: float,
    poison: int,
    all_queues_reaper: bool,
) -> Summary:
    fleet = run.fleet
    fleet.spawn_reaper(all_queues=all_queues_reaper)
    if poison:
        fleet.spawn_scheduler()
    initial = [fleet.spawn_worker() for _ in range(workers)]
    await fleet.wait_listening(initial, run.deadline)

    enqueued = 0
    killed_reaper = 0
    for index, size in enumerate(_waves(jobs, worker_kills + 1)):
        await run.enqueue(size)
        if index == 0:
            await run.enqueue_poison(poison)
        enqueued += size
        if index == worker_kills:
            break
        if not await run.wait_completed(enqueued - round(size * (1 - _KILL_AFTER_FRACTION))):
            break
        if killed_reaper < reaper_kills and index == worker_kills // 2:
            run.kill_reaper(all_queues=all_queues_reaper)
            killed_reaper += 1
        victim = await run.pick_victim()
        if victim is None:
            break
        await run.kill_worker(victim)

    await run.wait_completed(jobs)
    unsettled = await run.unsettled()
    failures = await run.invariants(unsettled) + await run.dead_poison()
    assert not failures, "; ".join(failures)
    return Summary(
        jobs=jobs,
        worker_kills=run.worker_kills,
        reaper_kills=killed_reaper,
        redeliveries=run.redeliveries,
        effect_workers=await run.effect_workers(),
        elapsed_s=time.monotonic() - started,
        seed=seed,
    )


@pytest.fixture
async def env(services: Services) -> AsyncIterator[ChaosEnv]:
    async with provision(services.redis_url, services.postgres_dsn) as chaos_env:
        yield chaos_env


def _seed() -> int:
    return int(os.environ.get("CHAOS_SEED", "20261006"))


async def test_chaos_no_lost_jobs_no_duplicate_effects(env: ChaosEnv) -> None:
    summary = await run_scenario(
        env,
        jobs=int(os.environ.get("CHAOS_JOBS", "2000")),
        workers=4,
        worker_kills=8,
        reaper_kills=1,
        seed=_seed(),
        deadline_s=float(os.environ.get("CHAOS_DEADLINE_S", "240")),
    )
    print(summary.line())


async def test_chaos_quick(env: ChaosEnv) -> None:
    summary = await run_scenario(
        env,
        jobs=200,
        workers=3,
        worker_kills=2,
        reaper_kills=0,
        seed=_seed(),
        deadline_s=90,
    )
    print(summary.line())


async def test_chaos_kills_land_mid_job_and_poison_jobs_are_dead_lettered(env: ChaosEnv) -> None:
    """Every handler holds its job for 150 ms, so a kill orphans jobs that are running."""
    summary = await run_scenario(
        env,
        jobs=300,
        workers=3,
        worker_kills=3,
        reaper_kills=1,
        seed=_seed(),
        deadline_s=120,
        handler="effect:150",
        poison=3,
    )
    assert summary.redeliveries > 0
    print(summary.line())


async def test_chaos_default_reaper_recovers_a_job_on_a_non_default_queue(env: ChaosEnv) -> None:
    """A default reaper finds queue `emails-*` in Redis even though RELAY_QUEUE names another."""
    env.queue = f"emails-{env.queue.removeprefix('chaos-')}"
    summary = await run_scenario(
        env,
        jobs=60,
        workers=2,
        worker_kills=2,
        reaper_kills=0,
        seed=_seed(),
        deadline_s=90,
        handler="effect:300",
        all_queues_reaper=True,
    )
    assert summary.redeliveries > 0
    print(summary.line())
