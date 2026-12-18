import asyncio
from typing import cast
from uuid import uuid4

from relay.broker import MemoryBroker
from relay.jobs import Job, Priority, Status


async def test_ready_jobs_use_strict_priority_and_fifo_per_queue() -> None:
    broker = MemoryBroker(clock=lambda: 100.0)
    low = Job(created_at=100.0, priority=Priority.LOW)
    normal = Job(created_at=100.0)
    high_first = Job(created_at=100.0, priority=Priority.HIGH)
    high_second = Job(created_at=100.0, priority=Priority.HIGH)
    isolated = Job(created_at=100.0, queue="other", priority=Priority.HIGH)
    for job in (low, high_first, normal, high_second, isolated):
        await broker.enqueue(job)

    assert await broker.depth("default") == 4
    assert await broker.depth("other") == 1
    for expected in (high_first, high_second):
        delivery = await broker.dequeue("default", "worker")
        assert delivery is not None and delivery.job.id == expected.id

    # Newly queued high-priority work still takes precedence over waiting low work.
    high_late = Job(created_at=100.0, priority=Priority.HIGH)
    await broker.enqueue(high_late)
    for expected in (high_late, normal, low):
        delivery = await broker.dequeue("default", "worker")
        assert delivery is not None and delivery.job.id == expected.id
    assert await broker.depth("default") == 0
    assert await broker.dequeue("default", "worker") is None
    assert await broker.depth("other") == 1


async def test_dequeue_and_ack_record_attempt_and_completion_time() -> None:
    now = 100.0
    broker = MemoryBroker(clock=lambda: now)
    job = Job(created_at=now, queue="billing", attempts=2)
    assert await broker.get(uuid4()) is None
    assert await broker.depth("billing") == 0
    await broker.enqueue(job)

    view = await broker.get(job.id)
    assert view is not None and view.status == Status.QUEUED
    assert view.updated_at == 100.0
    assert view.completed_at is None
    now = 101.0
    delivery = await broker.dequeue("billing", "worker")
    assert delivery is not None
    assert (delivery.queue, delivery.consumer, delivery.delivered_at) == ("billing", "worker", 101)
    assert delivery.job.attempts == 3
    view = await broker.get(job.id)
    assert view is not None and view.status == Status.RUNNING
    assert view.updated_at == 101.0
    assert view.job.attempts == 3

    now = 102.0
    assert broker.now() == 102.0
    await broker.ack(delivery)
    view = await broker.get(job.id)
    assert view is not None and view.status == Status.SUCCEEDED
    assert view.updated_at == view.completed_at == 102.0
    assert await broker.reclaim_stale("billing", "reaper", min_idle_ms=0) == []


async def test_promotion_holds_due_jobs_and_orders_ties_by_insertion() -> None:
    now = 100.0
    broker = MemoryBroker(clock=lambda: now)
    later = Job(created_at=now, run_at=103.0)
    first = Job(created_at=now, run_at=102.0)
    second = Job(created_at=now, run_at=102.0)
    for job in (later, first, second):
        await broker.enqueue(job)
    view = await broker.get(first.id)
    assert view is not None and view.status == Status.SCHEDULED
    assert await broker.promote_due() == 0

    now = 102.0
    assert await broker.dequeue("default", "worker") is None
    assert await broker.depth("default") == 0
    assert await broker.promote_due() == 2
    assert await broker.promote_due() == 0
    assert await broker.depth("default") == 2
    view = await broker.get(first.id)
    assert view is not None and view.status == Status.QUEUED and view.updated_at == 102.0
    for expected in (first, second):
        delivery = await broker.dequeue("default", "worker")
        assert delivery is not None and delivery.job.id == expected.id
    assert await broker.dequeue("default", "worker") is None
    now = 103.0
    assert await broker.promote_due() == 1
    delivery = await broker.dequeue("default", "worker")
    assert delivery is not None and delivery.job.id == later.id


async def test_retry_keeps_attempts_until_redelivery_and_dead_preserves_error() -> None:
    now = 100.0
    broker = MemoryBroker(clock=lambda: now)
    job = Job(created_at=now)
    await broker.enqueue(job)
    first = await broker.dequeue("default", "worker")
    assert first is not None

    await broker.retry(first, 3.0)
    view = await broker.get(job.id)
    assert view is not None and view.status == Status.SCHEDULED
    assert (view.job.attempts, view.job.run_at) == (1, 103.0)
    assert await broker.reclaim_stale("default", "reaper", min_idle_ms=0) == []
    now = 102.9
    assert await broker.promote_due() == 0
    now = 103.0
    assert await broker.promote_due() == 1
    second = await broker.dequeue("default", "worker")
    assert second is not None and second.job.attempts == 2

    await broker.retry(second, 0.0)
    assert await broker.dequeue("default", "worker") is None
    assert await broker.promote_due() == 1
    third = await broker.dequeue("default", "worker")
    assert third is not None and third.job.attempts == 3
    now = 104.0
    await broker.dead(third, "handler failed")
    view = await broker.get(job.id)
    assert view is not None and view.status == Status.DEAD
    assert view.error == "handler failed"
    assert view.updated_at == view.completed_at == 104.0
    assert await broker.reclaim_stale("default", "reaper", min_idle_ms=0) == []


async def test_heartbeat_reclaim_and_release_preserve_attempts_until_next_dequeue() -> None:
    now = 100.0
    broker = MemoryBroker(clock=lambda: now)
    job = Job(created_at=now)
    await broker.enqueue(job)
    original = await broker.dequeue("default", "worker")
    assert original is not None
    now = 100.5
    await broker.heartbeat(original)
    now = 101.0
    assert await broker.reclaim_stale("default", "worker", min_idle_ms=1_000) == []
    now = 101.5
    (reclaimed,) = await broker.reclaim_stale("default", "worker", min_idle_ms=1_000)
    assert reclaimed.receipt != original.receipt
    assert reclaimed.consumer == "worker"
    assert reclaimed.delivered_at == 101.5
    assert reclaimed.job.attempts == 1
    assert await broker.reclaim_stale("default", "reaper", min_idle_ms=1) == []

    now = 102.0
    await broker.heartbeat(original)
    await broker.ack(original)
    await broker.dead(original, "old worker failed")
    await broker.retry(original, 0)
    await broker.release(original)
    view = await broker.get(job.id)
    assert view is not None and view.status == Status.RUNNING and view.error is None
    now = 102.5
    (taken_over,) = await broker.reclaim_stale("default", "reaper", min_idle_ms=1_000)
    assert taken_over.consumer == "reaper"
    assert taken_over.job.attempts == 1
    await broker.release(taken_over)
    view = await broker.get(job.id)
    assert view is not None and view.status == Status.QUEUED
    assert view.job.run_at == 102.5
    assert view.job.attempts == 1
    assert await broker.depth("default") == 1
    redelivered = await broker.dequeue("default", "replacement")
    assert redelivered is not None and redelivered.job.attempts == 2
    await broker.ack(taken_over)
    view = await broker.get(job.id)
    assert view is not None and view.status == Status.RUNNING


async def test_reclaim_count_and_queue_scope_prioritize_high_then_fifo() -> None:
    now = 100.0
    broker = MemoryBroker(clock=lambda: now)
    low = Job(created_at=now, priority=Priority.LOW)
    await broker.enqueue(low)
    assert await broker.dequeue("default", "worker") is not None
    high_first = Job(created_at=now, priority=Priority.HIGH)
    high_second = Job(created_at=now, priority=Priority.HIGH)
    other = Job(created_at=now, queue="other", priority=Priority.HIGH)
    for job in (high_first, high_second, other):
        await broker.enqueue(job)
        assert await broker.dequeue(job.queue, "worker") is not None

    now = 101.0
    claims = await broker.reclaim_stale("default", "reaper", min_idle_ms=1_000, count=2)
    assert [claim.job.id for claim in claims] == [high_first.id, high_second.id]
    (remaining,) = await broker.reclaim_stale("default", "reaper", min_idle_ms=1_000)
    assert remaining.job.id == low.id
    (isolated,) = await broker.reclaim_stale("other", "reaper", min_idle_ms=1_000)
    assert isolated.job.id == other.id


async def test_blocking_dequeue_wakes_when_work_is_promoted() -> None:
    now = 100.0
    broker = MemoryBroker(clock=lambda: now)
    job = Job(created_at=now, run_at=101.0)
    await broker.enqueue(job)
    async with asyncio.TaskGroup() as group:
        waiting = group.create_task(broker.dequeue("default", "worker", block_ms=1_000))
        await asyncio.sleep(0)
        assert not waiting.done()
        now = 101.0
        assert await broker.promote_due() == 1
    delivery = waiting.result()
    assert delivery is not None and delivery.job.id == job.id
    assert await broker.dequeue("default", "worker", block_ms=1) is None


async def test_duplicate_enqueue_and_mutable_snapshots_cannot_change_queued_job() -> None:
    broker = MemoryBroker(clock=lambda: 100.0)
    job = Job(created_at=100.0, payload={"items": ["original"]})
    await broker.enqueue(job)
    cast(list[str], job.payload["items"]).append("caller change")
    await broker.enqueue(job)
    view = await broker.get(job.id)
    assert view is not None
    cast(list[str], view.job.payload["items"]).append("viewer change")
    delivery = await broker.dequeue("default", "worker")
    assert delivery is not None and delivery.job.payload == {"items": ["original"]}
    cast(list[str], delivery.job.payload["items"]).append("handler change")
    await broker.ack(delivery)
    view = await broker.get(job.id)
    assert view is not None and view.job.payload == {"items": ["original"]}
    assert await broker.dequeue("default", "worker") is None


async def test_heartbeat_reports_whether_the_lease_is_still_held() -> None:
    broker = MemoryBroker(clock=lambda: 100.0)
    job = Job(created_at=0, run_at=0)
    await broker.enqueue(job)
    delivery = await broker.dequeue("default", "worker")
    assert delivery is not None
    assert await broker.heartbeat(delivery) is True
    await broker.release(delivery)
    assert await broker.heartbeat(delivery) is False


async def test_release_can_refund_the_attempt_of_a_delivery_that_never_ran() -> None:
    broker = MemoryBroker(clock=lambda: 100.0)
    job = Job(created_at=0, run_at=0)
    await broker.enqueue(job)
    delivery = await broker.dequeue("default", "worker")
    assert delivery is not None and delivery.job.attempts == 1
    await broker.release(delivery, refund_attempt=True)
    view = await broker.get(job.id)
    assert view is not None and view.status is Status.QUEUED and view.job.attempts == 0
    again = await broker.dequeue("default", "worker")
    assert again is not None and again.job.attempts == 1
