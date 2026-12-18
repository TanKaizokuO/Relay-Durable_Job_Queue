import asyncio

import pytest

from relay.broker import MemoryBroker
from relay.jobs import Delivery, Job, Status
from relay.memory import InMemoryStore, RecordingMetrics
from relay.retry import FixedDelay
from relay.worker import Worker


async def test_timeout_cancels_handler_and_dead_letters_final_attempt() -> None:
    broker = MemoryBroker()
    store = InMemoryStore()
    stopped = asyncio.Event()
    job = Job(max_attempts=1)
    await broker.enqueue(job)

    async def handler(_: Job) -> None:
        try:
            await asyncio.Event().wait()
        finally:
            stopped.set()

    worker = Worker(broker, handler, consumer="worker", timeout=0.02, dead_letters=store)
    assert await worker.run_one()
    assert stopped.is_set()
    view = await broker.get(job.id)
    assert view is not None and view.status is Status.DEAD
    letter = await store.get(job.id)
    assert letter is not None and letter.error == "TimeoutError"


async def test_failure_retries_then_dead_letters_when_attempts_run_out() -> None:
    now = 100.0
    broker = MemoryBroker(clock=lambda: now)
    store = InMemoryStore()
    metrics = RecordingMetrics()
    attempts: list[int] = []

    async def handler(job: Job) -> None:
        attempts.append(job.attempts)
        raise RuntimeError("mail server unavailable")

    job = Job(queue="mail", created_at=now, run_at=now, max_attempts=2)
    await broker.enqueue(job)
    worker = Worker(
        broker,
        handler,
        consumer="worker",
        queue="mail",
        retry_policies={"mail": FixedDelay(3)},
        completions=store,
        dead_letters=store,
        metrics=metrics,
    )
    assert await worker.run_one()
    view = await broker.get(job.id)
    assert view is not None and view.status is Status.SCHEDULED
    assert view.job.run_at == 103.0
    assert await store.get(job.id) is None

    now = 103.0
    assert await broker.promote_due() == 1
    assert await worker.run_one()
    view = await broker.get(job.id)
    assert view is not None and view.status is Status.DEAD
    assert view.error == "mail server unavailable"
    letter = await store.get(job.id)
    assert letter is not None and letter.error == "mail server unavailable"
    assert attempts == [1, 2]
    assert metrics.calls.count(("job_retried", "mail")) == 1
    assert metrics.calls.count(("job_dead", "mail")) == 1


async def test_completed_delivery_is_acked_without_running_effect_again() -> None:
    broker = MemoryBroker()
    store = InMemoryStore()
    job = Job()
    effects: list[Job] = []

    async def commit_effect() -> None:
        effects.append(job)

    async def handler(delivered: Job) -> None:
        effects.append(delivered)

    await broker.enqueue(job)
    assert await store.execute_once(job, commit_effect)
    worker = Worker(broker, handler, consumer="worker", completions=store)
    assert await worker.run_one()
    view = await broker.get(job.id)
    assert view is not None and view.status is Status.SUCCEEDED
    assert effects == [job]


async def test_worker_heartbeats_while_handler_waits() -> None:
    heartbeat = asyncio.Event()

    class ObservedBroker(MemoryBroker):
        async def heartbeat(self, delivery: Delivery) -> bool:
            held = await super().heartbeat(delivery)
            heartbeat.set()
            return held

    broker = ObservedBroker()
    job = Job()
    await broker.enqueue(job)

    async def handler(_: Job) -> None:
        await heartbeat.wait()

    worker = Worker(broker, handler, consumer="worker", timeout=1.0, heartbeat_s=0.001)
    assert await worker.run_one()
    view = await broker.get(job.id)
    assert heartbeat.is_set()
    assert view is not None and view.status is Status.SUCCEEDED


async def test_cancelling_worker_leaves_delivery_reclaimable() -> None:
    broker = MemoryBroker()
    store = InMemoryStore()
    started = asyncio.Event()
    job = Job()
    await broker.enqueue(job)

    async def handler(_: Job) -> None:
        started.set()
        await asyncio.Event().wait()

    worker = Worker(broker, handler, consumer="worker", completions=store, dead_letters=store)
    async with asyncio.TaskGroup() as group:
        running = group.create_task(worker.run_one())
        await asyncio.wait_for(started.wait(), timeout=1.0)
        running.cancel()
        with pytest.raises(asyncio.CancelledError):
            await running

    view = await broker.get(job.id)
    assert view is not None and view.status is Status.RUNNING
    reclaimed = await broker.reclaim_stale("default", "reaper", min_idle_ms=0)
    assert [delivery.job.id for delivery in reclaimed] == [job.id]


async def test_cancelling_as_the_handler_returns_does_not_ack() -> None:
    broker = MemoryBroker()
    job = Job()
    await broker.enqueue(job)

    async def handler(_: Job) -> None:
        running.cancel()

    worker = Worker(broker, handler, consumer="worker")
    running = asyncio.create_task(worker.run_one())
    with pytest.raises(asyncio.CancelledError):
        await running

    view = await broker.get(job.id)
    assert view is not None and view.status is Status.RUNNING


async def test_run_forever_finishes_current_job_and_stops_before_the_next() -> None:
    broker = MemoryBroker(clock=lambda: 50.0)
    metrics = RecordingMetrics()
    stop = asyncio.Event()
    first = Job(created_at=45.0, run_at=45.0)
    second = Job(created_at=48.0, run_at=48.0)
    await broker.enqueue(first)
    await broker.enqueue(second)

    async def handler(_: Job) -> None:
        stop.set()

    worker = Worker(broker, handler, consumer="worker", metrics=metrics)
    await asyncio.wait_for(worker.run_forever(stop, poll_ms=25), timeout=1.0)
    first_view = await broker.get(first.id)
    second_view = await broker.get(second.id)
    assert first_view is not None and first_view.status is Status.SUCCEEDED
    assert second_view is not None and second_view.status is Status.QUEUED
    assert ("set_depth", "default", 1) in metrics.calls
    assert ("job_finished", "default", "succeeded", 5.0) in metrics.calls
