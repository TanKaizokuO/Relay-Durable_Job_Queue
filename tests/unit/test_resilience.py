import asyncio
from collections import Counter
from collections.abc import Awaitable, Callable
from typing import Any

import psycopg
import pytest
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import ResponseError
from redis.exceptions import TimeoutError as RedisTimeoutError

from relay.broker import MemoryBroker
from relay.dispatcher import PriorityDispatcher
from relay.jobs import Delivery, Job, Status
from relay.memory import InMemoryDeduper, InMemoryStore, RecordingMetrics
from relay.reaper import Reaper
from relay.resilience import Backoff, is_transient
from relay.scheduler import Scheduler
from relay.worker import Worker


def fast() -> Backoff:
    return Backoff(base_s=0.001, cap_s=0.005)


class Clock:
    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


class FlakyBroker(MemoryBroker):
    """Fails the first N calls of each named method, then behaves."""

    def __init__(
        self, clock: Callable[[], float], failures: dict[str, int], error: Exception | None = None
    ) -> None:
        super().__init__(clock)
        self.failures = dict(failures)
        self.error = error if error is not None else ConnectionError("redis is down")
        self.calls: Counter[str] = Counter()

    def _maybe_fail(self, name: str) -> None:
        self.calls[name] += 1
        if self.failures.get(name, 0) > 0:
            self.failures[name] -= 1
            raise self.error

    async def dequeue(self, queue: str, consumer: str, *, block_ms: int = 0) -> Delivery | None:
        self._maybe_fail("dequeue")
        return await super().dequeue(queue, consumer, block_ms=block_ms)

    async def heartbeat(self, delivery: Delivery) -> bool:
        self._maybe_fail("heartbeat")
        return await super().heartbeat(delivery)

    async def ack(self, delivery: Delivery) -> None:
        self._maybe_fail("ack")
        await super().ack(delivery)

    async def depth(self, queue: str) -> int:
        self._maybe_fail("depth")
        return await super().depth(queue)

    async def promote_due(self) -> int:
        self._maybe_fail("promote_due")
        return await super().promote_due()

    async def enqueue(self, job: Job) -> None:
        self._maybe_fail("enqueue")
        await super().enqueue(job)

    async def reclaim_stale(
        self, queue: str, consumer: str, *, min_idle_ms: int, count: int = 100
    ) -> list[Delivery]:
        self._maybe_fail("reclaim_stale")
        return await super().reclaim_stale(queue, consumer, min_idle_ms=min_idle_ms, count=count)


async def until(condition: Callable[[], Awaitable[bool]], limit_s: float = 3.0) -> None:
    async with asyncio.timeout(limit_s):
        while not await condition():  # noqa: ASYNC110
            await asyncio.sleep(0.005)


async def finished(broker: MemoryBroker, jobs: list[Job]) -> bool:
    views = [await broker.get(job.id) for job in jobs]
    return all(view is not None and view.status is Status.SUCCEEDED for view in views)


def test_transient_errors_are_connection_failures_only() -> None:
    assert is_transient(ConnectionError("reset"))
    assert is_transient(RedisConnectionError("refused"))
    assert is_transient(RedisTimeoutError("slow"))
    assert is_transient(psycopg.OperationalError("server closed the connection"))
    assert is_transient(ResponseError("NOGROUP No such consumer group"))
    assert is_transient(ResponseError("LOADING Redis is loading the dataset in memory"))
    assert not is_transient(ResponseError("WRONGTYPE Operation against a key"))
    assert not is_transient(ValueError("bug"))
    assert not is_transient(TypeError("bug"))
    assert not is_transient(psycopg.ProgrammingError("syntax error"))


def test_backoff_grows_to_the_cap_and_resets() -> None:
    backoff = Backoff(base_s=1, cap_s=5, jitter=0)
    assert [backoff.next_delay() for _ in range(5)] == [1, 2, 4, 5, 5]
    backoff.reset()
    assert backoff.next_delay() == 1
    jittery = Backoff(base_s=1, cap_s=5, jitter=0.5)
    assert all(0.5 <= jittery.next_delay() <= 5 for _ in range(20))


async def test_dispatcher_survives_connection_errors_and_loses_no_job() -> None:
    clock = Clock()
    broker = FlakyBroker(clock, {"dequeue": 3, "heartbeat": 2, "depth": 2})
    jobs = [Job(created_at=0, run_at=0) for _ in range(4)]
    for job in jobs:
        await broker.enqueue(job)
    stop = asyncio.Event()

    async def handler(job: Job) -> None:
        await asyncio.sleep(0.01)

    worker = Worker(broker, handler, consumer="w", heartbeat_s=0.002, metrics=RecordingMetrics())
    dispatcher = PriorityDispatcher(worker, concurrency=2, prefetch=3, backoff=fast())
    task = asyncio.create_task(dispatcher.run(stop))
    try:
        await until(lambda: finished(broker, jobs))
        assert not task.done()
        assert broker.failures == {"dequeue": 0, "heartbeat": 0, "depth": 0}
    finally:
        stop.set()
        await asyncio.wait_for(task, 2)
    for job in jobs:
        view = await broker.get(job.id)
        assert view is not None and view.job.attempts == 1


async def test_failed_ack_keeps_the_dispatcher_running_and_the_reaper_recovers_the_job() -> None:
    clock = Clock()
    broker = FlakyBroker(clock, {"ack": 1})
    jobs = [Job(created_at=0, run_at=0) for _ in range(3)]
    for job in jobs:
        await broker.enqueue(job)
    stop = asyncio.Event()
    runs: Counter[Any] = Counter()

    async def handler(job: Job) -> None:
        runs[job.id] += 1

    worker = Worker(broker, handler, consumer="w", heartbeat_s=0.002)
    dispatcher = PriorityDispatcher(worker, concurrency=1, backoff=fast())
    task = asyncio.create_task(dispatcher.run(stop))
    try:

        async def two_succeeded() -> bool:
            views = [await broker.get(job.id) for job in jobs]
            return sum(1 for v in views if v is not None and v.status is Status.SUCCEEDED) == 2

        await until(two_succeeded)
        assert not task.done()
        # The unacknowledged job is still leased; once it goes idle the reaper recovers it.
        clock.now += 60
        assert await Reaper(broker, ["default"], min_idle_ms=30_000).run_once() == 1
        await until(lambda: finished(broker, jobs))
    finally:
        stop.set()
        await asyncio.wait_for(task, 2)
    assert all(runs[job.id] >= 1 for job in jobs)


async def test_worker_run_forever_survives_connection_errors() -> None:
    broker = FlakyBroker(Clock(), {"dequeue": 3})
    job = Job(created_at=0, run_at=0)
    await broker.enqueue(job)
    stop = asyncio.Event()
    worker = Worker(broker, _noop, consumer="w")
    task = asyncio.create_task(worker.run_forever(stop, poll_ms=1, backoff=fast()))
    try:
        await until(lambda: finished(broker, [job]))
        assert not task.done()
    finally:
        stop.set()
        await asyncio.wait_for(task, 2)


async def test_heartbeat_errors_do_not_cancel_a_running_handler() -> None:
    broker = FlakyBroker(Clock(), {"heartbeat": 3})
    job = Job(created_at=0, run_at=0)
    await broker.enqueue(job)
    done = asyncio.Event()

    async def handler(_: Job) -> None:
        await asyncio.wait_for(done.wait(), 2)

    worker = Worker(broker, handler, consumer="w", heartbeat_s=0.002)
    run = asyncio.create_task(worker.run_one())
    await until(lambda: _drained(broker.failures["heartbeat"]))
    done.set()
    assert await asyncio.wait_for(run, 2)
    view = await broker.get(job.id)
    assert view is not None and view.status is Status.SUCCEEDED


async def test_reaper_survives_connection_errors_and_then_reclaims() -> None:
    clock = Clock()
    broker = FlakyBroker(clock, {"reclaim_stale": 3})
    job = Job(created_at=0, run_at=0)
    await broker.enqueue(job)
    assert await broker.dequeue("default", "dead-worker") is not None
    clock.now += 60
    stop = asyncio.Event()
    reaper = Reaper(broker, ["default"], min_idle_ms=30_000, backoff=fast())
    task = asyncio.create_task(reaper.run_forever(stop, interval_s=0.005))
    try:

        async def queued() -> bool:
            view = await broker.get(job.id)
            return view is not None and view.status is Status.QUEUED

        await until(queued)
        assert not task.done()
    finally:
        stop.set()
        await asyncio.wait_for(task, 2)


async def test_scheduler_survives_connection_errors_and_promotes_due_jobs() -> None:
    clock = Clock()
    broker = FlakyBroker(clock, {"promote_due": 3})
    job = Job(created_at=clock.now, run_at=clock.now + 5)
    await broker.enqueue(job)
    clock.now += 10
    stop = asyncio.Event()
    task = asyncio.create_task(Scheduler(broker, backoff=fast()).run_forever(stop, tick_s=0.005))
    try:

        async def queued() -> bool:
            view = await broker.get(job.id)
            return view is not None and view.status is Status.QUEUED

        await until(queued)
        assert not task.done()
    finally:
        stop.set()
        await asyncio.wait_for(task, 2)


async def test_cron_slot_is_enqueued_once_when_the_enqueue_fails_first() -> None:
    clock = Clock()
    clock.now = 1_700_000_000.0
    broker = FlakyBroker(clock, {"enqueue": 2})
    scheduler = Scheduler(broker, deduper=InMemoryDeduper(), backoff=fast())
    made: list[Job] = []

    def make_job() -> Job:
        job = Job(created_at=clock.now, run_at=clock.now)
        made.append(job)
        return job

    scheduler.add_cron("tick", "* * * * *", make_job)
    clock.now += 61
    stop = asyncio.Event()
    task = asyncio.create_task(scheduler.run_forever(stop, tick_s=0.005))
    try:

        async def enqueued() -> bool:
            return await broker.depth("default") == 1

        await until(enqueued)
        await asyncio.sleep(0.03)
        assert not task.done()
    finally:
        stop.set()
        await asyncio.wait_for(task, 2)
    assert await broker.depth("default") == 1
    assert len({job.id for job in made}) == 1


@pytest.mark.parametrize("error", [RuntimeError("bug"), TypeError("bug")])
async def test_programming_errors_surface_from_every_loop(error: Exception) -> None:
    stop = asyncio.Event()
    clock = Clock()

    async def run_dispatcher() -> None:
        broker = FlakyBroker(clock, {"dequeue": 1}, error)
        await PriorityDispatcher(Worker(broker, _noop, consumer="w"), backoff=fast()).run(stop)

    async def run_worker() -> None:
        broker = FlakyBroker(clock, {"dequeue": 1}, error)
        await Worker(broker, _noop, consumer="w").run_forever(stop, backoff=fast())

    async def run_reaper() -> None:
        broker = FlakyBroker(clock, {"reclaim_stale": 1}, error)
        await Reaper(broker, ["default"], backoff=fast()).run_forever(stop)

    async def run_scheduler() -> None:
        broker = FlakyBroker(clock, {"promote_due": 1}, error)
        await Scheduler(broker, backoff=fast()).run_forever(stop)

    for run in (run_dispatcher, run_worker, run_reaper, run_scheduler):
        with pytest.raises(type(error), match="bug"):
            await asyncio.wait_for(run(), 2)


async def test_programming_error_in_a_running_job_task_surfaces() -> None:
    broker = FlakyBroker(Clock(), {"ack": 1}, RuntimeError("bug"))
    await broker.enqueue(Job(created_at=0, run_at=0))
    dispatcher = PriorityDispatcher(Worker(broker, _noop, consumer="w"), backoff=fast())
    with pytest.raises(RuntimeError, match="bug"):
        await asyncio.wait_for(dispatcher.run(asyncio.Event()), 2)


async def test_shutdown_is_prompt_during_a_long_backoff() -> None:
    clock = Clock()
    always = {"dequeue": 10**9, "reclaim_stale": 10**9, "promote_due": 10**9}

    def slow() -> Backoff:
        return Backoff(base_s=60, cap_s=60)

    async def dispatcher(b: MemoryBroker, s: asyncio.Event) -> None:
        await PriorityDispatcher(Worker(b, _noop, consumer="w"), backoff=slow()).run(s)

    async def worker(b: MemoryBroker, s: asyncio.Event) -> None:
        await Worker(b, _noop, consumer="w").run_forever(s, backoff=slow())

    async def reaper(b: MemoryBroker, s: asyncio.Event) -> None:
        await Reaper(b, ["default"], backoff=slow()).run_forever(s)

    async def scheduler(b: MemoryBroker, s: asyncio.Event) -> None:
        await Scheduler(b, backoff=slow()).run_forever(s)

    for build in (dispatcher, worker, reaper, scheduler):
        broker = FlakyBroker(clock, always)
        stop = asyncio.Event()
        task = asyncio.create_task(build(broker, stop))
        await asyncio.sleep(0.05)
        assert not task.done()
        stop.set()
        await asyncio.wait_for(task, 1)


async def _noop(_: Job) -> None:
    return None


async def _drained(remaining: int) -> bool:
    return remaining == 0


class FlakyStore(InMemoryStore):
    def __init__(self, failures: int) -> None:
        super().__init__()
        self.failures = failures

    async def add(self, job: Job, error: str) -> None:
        if self.failures > 0:
            self.failures -= 1
            raise psycopg.OperationalError("the database is restarting")
        await super().add(job, error)


async def test_final_failure_is_listed_before_the_job_is_marked_dead() -> None:
    clock = Clock()
    broker = MemoryBroker(clock)
    store = FlakyStore(failures=1)
    job = Job(created_at=0, run_at=0, max_attempts=1)
    await broker.enqueue(job)

    async def failing(_: Job) -> None:
        raise RuntimeError("always fails")

    worker = Worker(broker, failing, consumer="w", dead_letters=store)
    with pytest.raises(psycopg.OperationalError):
        await worker.run_one()
    # The dead-letter row could not be written, so the job must not be dead yet.
    view = await broker.get(job.id)
    assert view is not None and view.status is Status.RUNNING
    assert await store.get(job.id) is None

    clock.now += 60
    reaper = Reaper(broker, ["default"], min_idle_ms=30_000, dead_letters=store)
    assert await reaper.run_once() == 1
    view = await broker.get(job.id)
    assert view is not None and view.status is Status.DEAD
    assert await store.get(job.id) is not None
