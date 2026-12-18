import asyncio

from relay.broker import MemoryBroker
from relay.jobs import Job, Status
from relay.memory import InMemoryStore, RecordingMetrics
from relay.reaper import Reaper


class Clock:
    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now


async def test_reaper_releases_stale_delivery_and_leaves_fresh_delivery() -> None:
    clock = Clock()
    broker = MemoryBroker(clock)
    stale = Job(queue="first", created_at=0)
    fresh = Job(queue="second", created_at=0)
    await broker.enqueue(stale)
    await broker.enqueue(fresh)
    original = await broker.dequeue("first", "old-worker")
    assert original is not None and original.job.attempts == 1
    clock.now = 5
    assert await broker.dequeue("second", "active-worker") is not None
    clock.now = 10
    reaper = Reaper(broker, ["first", "second"], min_idle_ms=10000)
    assert await reaper.run_once() == 1
    redelivered = await broker.dequeue("first", "new-worker")
    assert redelivered is not None
    assert redelivered.job.id == stale.id and redelivered.job.attempts == 2
    view = await broker.get(fresh.id)
    assert view is not None and view.status == Status.RUNNING
    assert await broker.dequeue("second", "new-worker") is None


async def test_reaper_dead_letters_exhausted_delivery() -> None:
    clock = Clock()
    broker = MemoryBroker(clock)
    store = InMemoryStore(clock)
    metrics = RecordingMetrics()
    job = Job(queue="poison", created_at=0, max_attempts=1)
    await broker.enqueue(job)
    assert await broker.dequeue("poison", "worker") is not None
    clock.now = 30
    reaper = Reaper(broker, ["poison"], dead_letters=store, metrics=metrics)
    assert await reaper.run_once() == 1
    view = await broker.get(job.id)
    letter = await store.get(job.id)
    assert view is not None and view.status == Status.DEAD
    assert letter is not None and letter.job.id == job.id
    assert letter.error == view.error
    assert metrics.calls == [("job_dead", "poison")]
    assert await broker.dequeue("poison", "another-worker") is None
    assert await reaper.run_once() == 0


async def test_reaper_run_forever_stops_promptly() -> None:
    reaper = Reaper(MemoryBroker(Clock()), ["default"])
    stop = asyncio.Event()
    task = asyncio.create_task(reaper.run_forever(stop, interval_s=3600))
    await asyncio.sleep(0)
    stop.set()
    await asyncio.wait_for(task, timeout=1)


async def test_reaper_covers_every_queue_by_default_and_can_be_limited() -> None:
    clock = Clock()
    broker = MemoryBroker(clock)
    jobs = [Job(queue=name, created_at=0) for name in ("default", "emails", "billing")]
    for job in jobs:
        await broker.enqueue(job)
        assert await broker.dequeue(job.queue, "dead-worker") is not None
    clock.now = 10
    assert await Reaper(broker, ["emails"], min_idle_ms=1000).run_once() == 1
    assert await Reaper(broker, min_idle_ms=1000).run_once() == 2
    for job in jobs:
        view = await broker.get(job.id)
        assert view is not None and view.status == Status.QUEUED
