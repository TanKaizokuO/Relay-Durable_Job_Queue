import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass
from typing import cast
from uuid import uuid4

import pytest
from conftest import Services
from redis.asyncio import Redis

from relay.broker import Broker, MemoryBroker
from relay.jobs import Delivery, Job, Priority, Status
from relay.redis_broker import RedisStreamsBroker

_VISIBILITY_MS = 60_000


@dataclass
class Clock:
    value: float = 100.0

    def __call__(self) -> float:
        return self.value


@dataclass(frozen=True)
class BrokerCase:
    broker: Broker
    clock: Clock
    age_pending: Callable[[Delivery], Awaitable[None]]


@pytest.fixture(params=["memory", pytest.param("redis", marks=pytest.mark.integration)])
async def case(request: pytest.FixtureRequest) -> AsyncIterator[BrokerCase]:
    clock = Clock()
    if request.param == "memory":

        async def age_memory_delivery(_delivery: Delivery) -> None:
            clock.value += _VISIBILITY_MS / 1000

        yield BrokerCase(MemoryBroker(clock=clock), clock, age_memory_delivery)
        return

    services = cast(Services, request.getfixturevalue("services"))
    prefix = f"relay:test:{uuid4().hex}"
    group = "contract"
    async with Redis.from_url(services.redis_url) as redis:

        async def age_redis_delivery(delivery: Delivery) -> None:
            # Redis measures PEL idle time independently of our wall clock. Age the only
            # pending entry for this consumer using XCLAIM IDLE without transferring it.
            stream = f"{prefix}:{delivery.queue}:{delivery.job.priority}"
            pending = await redis.xpending_range(stream, group, "-", "+", 2, delivery.consumer)
            assert len(pending) == 1
            await redis.xclaim(
                stream,
                group,
                delivery.consumer,
                0,
                [cast(bytes, pending[0]["message_id"])],
                idle=_VISIBILITY_MS,
                justid=True,
            )
            clock.value += _VISIBILITY_MS / 1000

        try:
            yield BrokerCase(
                RedisStreamsBroker(redis, prefix=prefix, clock=clock, group=group),
                clock,
                age_redis_delivery,
            )
        finally:
            keys = [key async for key in redis.scan_iter(match=f"{prefix}:*")]
            if keys:
                await redis.delete(*keys)


async def test_dequeue_prioritizes_and_preserves_fifo(case: BrokerCase) -> None:
    broker = case.broker
    priorities = [Priority.LOW, Priority.HIGH, Priority.NORMAL, Priority.HIGH, Priority.LOW]
    jobs = [Job(priority=priority, created_at=100) for priority in priorities]
    for job in jobs:
        await broker.enqueue(job)
    assert await broker.depth("default") == len(jobs)
    assert await broker.dequeue("other", "worker") is None
    assert await broker.depth("other") == 0

    for remaining, index in zip(range(4, -1, -1), [1, 3, 2, 0, 4], strict=True):
        delivery = await broker.dequeue("default", "worker")
        assert delivery is not None and delivery.job.id == jobs[index].id
        assert delivery.job.attempts == 1
        assert await broker.depth("default") == remaining
    assert await broker.dequeue("default", "worker") is None


async def test_concurrent_promotion_moves_each_due_job_once(case: BrokerCase) -> None:
    broker = case.broker
    later = Job(created_at=100, run_at=110)
    first = Job(created_at=100, run_at=103)
    second = Job(created_at=100, run_at=103)
    other = Job(created_at=100, run_at=103, queue="other")
    future = Job(created_at=100, run_at=120)
    for job in [later, first, second, other, future]:
        await broker.enqueue(job)
    view = await broker.get(first.id)
    assert view is not None and view.status is Status.SCHEDULED
    assert await broker.depth("default") == 0
    assert await broker.promote_due() == 0

    case.clock.value = 110
    counts = await asyncio.gather(*(broker.promote_due() for _ in range(4)))
    assert sum(counts) == 4
    assert await broker.promote_due() == 0
    assert await broker.depth("default") == 3
    assert await broker.depth("other") == 1
    for job in [first, second, later, other]:
        view = await broker.get(job.id)
        assert view is not None and view.status is Status.QUEUED and view.updated_at == 110
        delivery = await broker.dequeue(job.queue, "worker")
        assert delivery is not None and delivery.job.id == job.id
        assert delivery.job.attempts == 1
    assert await broker.dequeue("default", "worker") is None
    assert await broker.dequeue("other", "worker") is None
    future_view = await broker.get(future.id)
    assert future_view is not None and future_view.status is Status.SCHEDULED


async def test_retry_and_terminal_transitions_preserve_job_state(case: BrokerCase) -> None:
    broker = case.broker
    payload = {"empty": [], "large": 2**60 + 1, "nested": {"message": "こんにちは"}}
    job = Job(created_at=100, payload=payload)
    assert await broker.get(job.id) is None
    await broker.enqueue(job)
    await broker.enqueue(job)
    assert await broker.depth("default") == 1
    queued = await broker.get(job.id)
    assert queued is not None and queued.status is Status.QUEUED and queued.job == job
    first = await broker.dequeue("default", "worker")
    assert first is not None and first.job.attempts == 1
    assert first.delivered_at == 100 and first.consumer == "worker" and first.queue == "default"
    running = await broker.get(job.id)
    assert running is not None and running.status is Status.RUNNING and running.job == first.job

    case.clock.value = 101
    await broker.retry(first, 3)
    scheduled = await broker.get(job.id)
    assert scheduled is not None and scheduled.status is Status.SCHEDULED
    assert scheduled.job.attempts == 1 and scheduled.job.run_at == 104
    assert scheduled.error is None and scheduled.completed_at is None
    assert await broker.depth("default") == 0
    case.clock.value = 103.9
    assert await broker.promote_due() == 0
    case.clock.value = 104
    assert await broker.promote_due() == 1
    second = await broker.dequeue("default", "worker")
    assert second is not None and second.job.id == job.id and second.job.attempts == 2
    assert second.job.payload == payload

    case.clock.value = 105
    await broker.ack(second)
    succeeded = await broker.get(job.id)
    assert succeeded is not None and succeeded.status is Status.SUCCEEDED
    assert succeeded.job == second.job and succeeded.error is None
    assert succeeded.updated_at == succeeded.completed_at == 105
    await broker.release(second)
    assert await broker.get(job.id) == succeeded
    assert await broker.depth("default") == 0

    doomed = Job(created_at=105, max_attempts=1)
    await broker.enqueue(doomed)
    last = await broker.dequeue("default", "worker")
    assert last is not None and last.job.id == doomed.id
    case.clock.value = 106
    await broker.dead(last, "unrecoverable")
    dead = await broker.get(doomed.id)
    assert dead is not None and dead.status is Status.DEAD
    assert dead.job.attempts == 1 and dead.error == "unrecoverable"
    assert dead.updated_at == dead.completed_at == 106
    assert await broker.depth("default") == 0


async def test_heartbeat_refreshes_lease_and_reclaim_fences_old_receipt(case: BrokerCase) -> None:
    broker = case.broker
    job = Job(created_at=100, priority=Priority.HIGH)
    await broker.enqueue(job)
    original = await broker.dequeue("default", "worker")
    assert original is not None
    await case.age_pending(original)
    await broker.heartbeat(original)
    assert await broker.reclaim_stale("default", "reaper", min_idle_ms=_VISIBILITY_MS) == []

    await case.age_pending(original)
    reclaimed = await broker.reclaim_stale("default", "reaper", min_idle_ms=_VISIBILITY_MS)
    assert len(reclaimed) == 1
    taken = reclaimed[0]
    assert taken.job == original.job and taken.job.attempts == 1
    assert taken.receipt != original.receipt and taken.consumer == "reaper"
    assert taken.delivered_at == case.clock.value
    await broker.ack(original)
    await broker.retry(original, 0)
    await broker.dead(original, "stale owner")
    await broker.release(original)
    view = await broker.get(job.id)
    assert view is not None and view.status is Status.RUNNING and view.error is None
    assert view.updated_at == case.clock.value
    assert await broker.depth("default") == 0
    assert await broker.reclaim_stale("default", "another", min_idle_ms=_VISIBILITY_MS) == []

    await case.age_pending(taken)
    await broker.heartbeat(original)
    reclaimed_again = await broker.reclaim_stale("default", "reaper", min_idle_ms=_VISIBILITY_MS)
    assert len(reclaimed_again) == 1 and reclaimed_again[0].receipt != taken.receipt
    await broker.release(taken)
    assert await broker.depth("default") == 0

    await broker.release(reclaimed_again[0])
    queued = await broker.get(job.id)
    assert queued is not None and queued.status is Status.QUEUED
    assert queued.job.attempts == 1 and queued.job.run_at == case.clock.value
    assert await broker.depth("default") == 1
    again = await broker.dequeue("default", "another")
    assert again is not None and again.job.id == job.id and again.job.attempts == 2


async def test_two_consumers_never_receive_the_same_entry(case: BrokerCase) -> None:
    broker = case.broker
    job = Job(created_at=100)
    await broker.enqueue(job)
    deliveries = await asyncio.gather(
        broker.dequeue("default", "left"), broker.dequeue("default", "right")
    )
    received = [delivery for delivery in deliveries if delivery is not None]
    assert len(received) == 1 and received[0].job.id == job.id
    assert await broker.depth("default") == 0
    assert await broker.dequeue("default", "third") is None


async def test_blocked_dequeue_wakes_when_a_job_arrives(case: BrokerCase) -> None:
    broker = case.broker
    job = Job(created_at=100, priority=Priority.LOW)
    waiter = asyncio.create_task(broker.dequeue("default", "waiting", block_ms=500))
    try:
        await asyncio.sleep(0)
        assert not waiter.done()
        await broker.enqueue(job)
        delivery = await waiter
    finally:
        if not waiter.done():
            waiter.cancel()
            await asyncio.gather(waiter, return_exceptions=True)
    assert delivery is not None and delivery.job.id == job.id
    assert await broker.dequeue("default", "waiting", block_ms=5) is None


async def test_heartbeat_returns_false_once_the_lease_is_gone(case: BrokerCase) -> None:
    broker = case.broker
    await broker.enqueue(Job(created_at=100))
    original = await broker.dequeue("default", "worker")
    assert original is not None
    assert await broker.heartbeat(original) is True
    await case.age_pending(original)
    reclaimed = await broker.reclaim_stale("default", "reaper", min_idle_ms=_VISIBILITY_MS)
    assert len(reclaimed) == 1
    assert await broker.heartbeat(original) is False
    assert await broker.heartbeat(reclaimed[0]) is True
    await broker.release(reclaimed[0])
    assert await broker.heartbeat(reclaimed[0]) is False


async def test_release_refunds_the_attempt_only_when_asked(case: BrokerCase) -> None:
    broker = case.broker
    job = Job(created_at=100)
    await broker.enqueue(job)
    first = await broker.dequeue("default", "worker")
    assert first is not None and first.job.attempts == 1
    await broker.release(first, refund_attempt=True)
    view = await broker.get(job.id)
    assert view is not None and view.status is Status.QUEUED and view.job.attempts == 0
    second = await broker.dequeue("default", "worker")
    assert second is not None and second.job.attempts == 1
    await broker.release(second)
    third = await broker.dequeue("default", "worker")
    assert third is not None and third.job.attempts == 2
    # A refund from a stale owner is ignored along with the rest of its release.
    await broker.release(second, refund_attempt=True)
    view = await broker.get(job.id)
    assert view is not None and view.status is Status.RUNNING and view.job.attempts == 2


async def test_retry_can_refund_the_attempt_and_waits_for_its_delay(case: BrokerCase) -> None:
    broker = case.broker
    job = Job(created_at=case.clock.value, run_at=case.clock.value)
    await broker.enqueue(job)
    first = await broker.dequeue("default", "worker")
    assert first is not None and first.job.attempts == 1
    await broker.retry(first, 3, refund_attempt=True)
    scheduled = await broker.get(job.id)
    assert scheduled is not None and scheduled.status is Status.SCHEDULED
    assert scheduled.job.attempts == 0 and scheduled.job.run_at == case.clock.value + 3
    assert await broker.dequeue("default", "worker") is None
    case.clock.value += 3
    assert await broker.promote_due() == 1
    second = await broker.dequeue("default", "worker")
    assert second is not None and second.job.attempts == 1


async def test_queues_lists_every_queue_that_accepted_a_job(case: BrokerCase) -> None:
    broker = case.broker
    assert await broker.queues() == []
    await broker.enqueue(Job(queue="emails"))
    await broker.enqueue(Job(queue="billing", run_at=case.clock.value + 60))
    await broker.enqueue(Job(queue="emails"))
    assert await broker.queues() == ["billing", "emails"]
