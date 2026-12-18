import asyncio

from relay.broker import MemoryBroker
from relay.dispatcher import PriorityDispatcher
from relay.jobs import Delivery, Job, Status
from relay.reaper import Reaper
from relay.worker import Worker

VISIBILITY_MS = 30_000


class Clock:
    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


class RecordingBroker(MemoryBroker):
    def __init__(self, clock: Clock) -> None:
        super().__init__(clock)
        self.deliveries: list[Delivery] = []

    async def dequeue(self, queue: str, consumer: str, *, block_ms: int = 0) -> Delivery | None:
        delivery = await super().dequeue(queue, consumer, block_ms=block_ms)
        if delivery is not None:
            self.deliveries.append(delivery)
        return delivery


async def test_prefetched_deliveries_keep_their_lease_while_a_long_job_runs() -> None:
    clock = Clock()
    broker = MemoryBroker(clock)
    jobs = [Job(created_at=0, run_at=0, max_attempts=2) for _ in range(4)]
    for job in jobs:
        await broker.enqueue(job)
    gate = asyncio.Event()
    first_started = asyncio.Event()
    stop = asyncio.Event()
    ran: list[Job] = []

    async def handler(job: Job) -> None:
        ran.append(job)
        if len(ran) == 1:
            first_started.set()
            await gate.wait()
        if len(ran) == len(jobs):
            stop.set()

    worker = Worker(broker, handler, consumer="busy", timeout=600, heartbeat_s=0.005)
    dispatcher = PriorityDispatcher(worker, concurrency=1, prefetch=3)
    reaper = Reaper(broker, ["default"], min_idle_ms=VISIBILITY_MS)
    task = asyncio.create_task(dispatcher.run(stop))
    try:
        await asyncio.wait_for(first_started.wait(), 2)
        # The handler outlasts the visibility timeout several times over.
        for _ in range(4):
            clock.now += VISIBILITY_MS / 1000 * 0.7
            await asyncio.sleep(0.05)
            assert await reaper.run_once() == 0
        gate.set()
        await asyncio.wait_for(task, 2)
    finally:
        gate.set()
        stop.set()
        await asyncio.gather(task, return_exceptions=True)

    assert len(ran) == len(jobs)
    for job in jobs:
        view = await broker.get(job.id)
        assert view is not None
        assert view.status is Status.SUCCEEDED
        assert view.job.attempts == 1


async def test_delivery_whose_lease_was_lost_is_not_run_from_the_stale_copy() -> None:
    clock = Clock()
    broker = RecordingBroker(clock)
    long_job = Job(created_at=0, run_at=0)
    held_job = Job(created_at=1, run_at=1)
    await broker.enqueue(long_job)
    await broker.enqueue(held_job)
    gate = asyncio.Event()
    long_started = asyncio.Event()
    stop = asyncio.Event()
    runs: list[Job] = []

    async def handler(job: Job) -> None:
        runs.append(job)
        if job.id == long_job.id:
            long_started.set()
            await gate.wait()
        elif len([r for r in runs if r.id == held_job.id]) == 1:
            stop.set()

    worker = Worker(broker, handler, consumer="busy", timeout=600, heartbeat_s=0.005)
    task = asyncio.create_task(PriorityDispatcher(worker, concurrency=1, prefetch=2).run(stop))
    try:
        await asyncio.wait_for(long_started.wait(), 2)
        stale = broker.deliveries[1]
        assert stale.job.id == held_job.id
        # Another process takes the lease away (and puts the job back on the queue).
        await broker.release(stale)
        await asyncio.sleep(0.05)
        gate.set()
        await asyncio.wait_for(task, 2)
        await asyncio.sleep(0.05)
    finally:
        gate.set()
        stop.set()
        await asyncio.gather(task, return_exceptions=True)

    assert [job.id for job in runs].count(held_job.id) == 1
    view = await broker.get(held_job.id)
    assert view is not None and view.status is Status.SUCCEEDED
    assert view.job.attempts == 2


async def test_graceful_stop_returns_unstarted_deliveries_without_burning_attempts() -> None:
    broker = MemoryBroker(Clock())
    jobs = [Job(created_at=0, run_at=0) for _ in range(3)]
    for job in jobs:
        await broker.enqueue(job)
    gate = asyncio.Event()
    started = asyncio.Event()
    stop = asyncio.Event()

    async def handler(job: Job) -> None:
        started.set()
        await gate.wait()

    worker = Worker(broker, handler, consumer="busy", timeout=600, heartbeat_s=0.005)
    task = asyncio.create_task(PriorityDispatcher(worker, concurrency=1, prefetch=3).run(stop))
    try:
        await asyncio.wait_for(started.wait(), 2)
        stop.set()
        gate.set()
        await asyncio.wait_for(task, 2)
    finally:
        gate.set()
        stop.set()
        await asyncio.gather(task, return_exceptions=True)

    views = [await broker.get(job.id) for job in jobs]
    states = sorted((view.status, view.job.attempts) for view in views if view is not None)
    assert states == [(Status.QUEUED, 0), (Status.QUEUED, 0), (Status.SUCCEEDED, 1)]
