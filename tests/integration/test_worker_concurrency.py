"""One `relay worker` process runs as many slow jobs at once as `--concurrency` says."""

import asyncio
import os
import signal
import socket
from contextlib import suppress
from uuid import uuid4

import pytest
from conftest import Services
from redis.asyncio import Redis

from relay.cli import build_parser, run
from relay.config import Settings
from relay.jobs import Job, Status
from relay.redis_broker import RedisStreamsBroker

pytestmark = pytest.mark.integration

_JOBS = 16


def _free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port: int = probe.getsockname()[1]
        return port


async def test_worker_runs_concurrency_slow_jobs_at_once(services: Services) -> None:
    running = peak = 0
    all_running = asyncio.Event()
    release = asyncio.Event()

    async def slow_handler(job: Job) -> None:
        nonlocal running, peak
        running += 1
        peak = max(peak, running)
        if running == _JOBS:
            all_running.set()
        try:
            await release.wait()
        finally:
            running -= 1

    queue = f"concurrency-{uuid4().hex}"
    args = build_parser().parse_args(
        ["worker", "--concurrency", str(_JOBS), "--metrics-port", str(_free_port())]
    )
    args.handler = slow_handler
    settings = Settings(
        redis_url=services.redis_url,
        postgres_dsn=services.postgres_dsn,
        queue=queue,
        consumer="concurrency-test",
    )
    async with Redis.from_url(services.redis_url) as redis:
        broker = RedisStreamsBroker(redis)
        jobs = [Job(queue=queue) for _ in range(_JOBS)]
        for job in jobs:
            await broker.enqueue(job)
        worker = asyncio.create_task(run(args, settings))
        try:
            with suppress(TimeoutError):
                await asyncio.wait_for(all_running.wait(), timeout=10)
            assert peak == _JOBS
            release.set()
            async with asyncio.timeout(20):
                for job in jobs:
                    while (view := await broker.get(job.id)) is None or (  # noqa: ASYNC110
                        view.status is not Status.SUCCEEDED
                    ):
                        await asyncio.sleep(0.05)
            os.kill(os.getpid(), signal.SIGTERM)
            await asyncio.wait_for(worker, timeout=30)
        finally:
            release.set()
            worker.cancel()
            await asyncio.gather(worker, return_exceptions=True)
