import asyncio
from collections.abc import AsyncIterator
from uuid import uuid4

import pytest
from conftest import Services
from redis.asyncio import Redis

from relay.dispatcher import PriorityDispatcher
from relay.jobs import Job, Status
from relay.reaper import Reaper
from relay.redis_broker import RedisStreamsBroker
from relay.worker import Worker

pytestmark = pytest.mark.integration

_VISIBILITY_MS = 300


@pytest.fixture
async def broker(services: Services) -> AsyncIterator[RedisStreamsBroker]:
    prefix = f"relay:test:{uuid4().hex}"
    async with Redis.from_url(services.redis_url) as redis:
        try:
            yield RedisStreamsBroker(redis, prefix=prefix)
        finally:
            keys = [key async for key in redis.scan_iter(match=f"{prefix}:*")]
            if keys:
                await redis.delete(*keys)


async def test_waiting_deliveries_survive_the_reaper_while_a_long_job_runs(
    broker: RedisStreamsBroker,
) -> None:
    jobs = [Job(max_attempts=2) for _ in range(4)]
    for job in jobs:
        await broker.enqueue(job)
    stop = asyncio.Event()
    handled: list[Job] = []

    async def handler(job: Job) -> None:
        handled.append(job)
        if len(handled) == 1:
            # Several times longer than the visibility timeout used by the reaper below.
            await asyncio.sleep(1.5)
        if len(handled) == len(jobs):
            stop.set()

    worker = Worker(broker, handler, consumer="busy", timeout=30, heartbeat_s=0.05)
    dispatcher = PriorityDispatcher(worker, concurrency=1, prefetch=4)
    reaper = Reaper(broker, ["default"], min_idle_ms=_VISIBILITY_MS)
    task = asyncio.create_task(dispatcher.run(stop))
    reclaimed = 0
    try:
        while not task.done():
            reclaimed += await reaper.run_once()
            await asyncio.wait({task}, timeout=0.1)
        await task
    finally:
        stop.set()
        await asyncio.gather(task, return_exceptions=True)

    assert reclaimed == 0
    assert len(handled) == len(jobs)
    for job in jobs:
        view = await broker.get(job.id)
        assert view is not None
        assert view.status is Status.SUCCEEDED and view.job.attempts == 1
