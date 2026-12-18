import asyncio
import time
from collections import defaultdict, deque
from collections.abc import Callable
from dataclasses import dataclass
from heapq import heappop, heappush
from itertools import count
from typing import Protocol
from uuid import UUID

from relay.jobs import Delivery, Job, JobView, Priority, Status

_PRIORITIES = (Priority.HIGH, Priority.NORMAL, Priority.LOW)


class Broker(Protocol):
    def now(self) -> float: ...

    async def enqueue(self, job: Job) -> None: ...

    async def dequeue(self, queue: str, consumer: str, *, block_ms: int = 0) -> Delivery | None: ...

    async def ack(self, delivery: Delivery) -> None: ...

    async def retry(
        self, delivery: Delivery, delay_s: float, *, refund_attempt: bool = False
    ) -> None:
        """Run the job again after ``delay_s``.

        ``refund_attempt`` gives back the attempt taken by dequeue; use it only when
        the failure was Relay's own, not the handler's.
        """
        ...

    async def dead(self, delivery: Delivery, error: str) -> None: ...

    async def heartbeat(self, delivery: Delivery) -> bool:
        """Refresh the lease; return False when the delivery no longer holds it."""
        ...

    async def promote_due(self) -> int: ...

    async def reclaim_stale(
        self, queue: str, consumer: str, *, min_idle_ms: int, count: int = 100
    ) -> list[Delivery]: ...

    async def release(self, delivery: Delivery, *, refund_attempt: bool = False) -> None:
        """Return the delivery to the ready queue.

        ``refund_attempt`` gives back the attempt taken by dequeue; use it only
        when the handler never started.
        """
        ...

    async def get(self, job_id: UUID) -> JobView | None: ...

    async def depth(self, queue: str) -> int: ...

    async def queues(self) -> list[str]:
        """Every queue that has ever accepted a job, sorted by name."""
        ...


@dataclass(slots=True)
class _Pending:
    view: JobView
    receipt: str
    consumer: str
    active_at: float

    def snapshot(self) -> Delivery:
        job = self.view.job.model_copy(deep=True)
        return Delivery(job, self.receipt, job.queue, self.consumer, self.active_at)


class MemoryBroker:
    """Single-event-loop broker; job state transitions never suspend."""

    def __init__(self, clock: Callable[[], float] = time.time) -> None:
        self._clock = clock
        self._jobs: dict[UUID, JobView] = {}
        self._ready: defaultdict[str, defaultdict[Priority, deque[JobView]]] = defaultdict(
            lambda: defaultdict(deque)
        )
        self._pending: defaultdict[str, defaultdict[Priority, dict[UUID, _Pending]]] = defaultdict(
            lambda: defaultdict(dict)
        )
        self._scheduled: list[tuple[float, int, JobView]] = []
        self._known_queues: set[str] = set()
        self._sequence = count()
        self._waiters: defaultdict[str, set[asyncio.Future[None]]] = defaultdict(set)

    def now(self) -> float:
        return self._clock()

    async def enqueue(self, job: Job) -> None:
        if job.id in self._jobs:
            return
        self._known_queues.add(job.queue)
        now = self.now()
        status = Status.QUEUED if job.run_at <= now else Status.SCHEDULED
        view = JobView(job=job.model_copy(deep=True), status=status, updated_at=now)
        self._jobs[job.id] = view
        if status == Status.QUEUED:
            self._make_ready(view, now)
        else:
            self._schedule(view, now)

    async def dequeue(self, queue: str, consumer: str, *, block_ms: int = 0) -> Delivery | None:
        delivery = self._dequeue(queue, consumer)
        if delivery is not None or block_ms <= 0:
            return delivery
        # Blocking is measured in real time, independently of the injected job clock.
        try:
            async with asyncio.timeout(block_ms / 1000):
                while delivery is None:
                    await self._wait_for_ready(queue)
                    delivery = self._dequeue(queue, consumer)
        except TimeoutError:
            return None
        return delivery

    async def ack(self, delivery: Delivery) -> None:
        if (pending := self._owned(delivery, remove=True)) is not None:
            now = self.now()
            pending.view.status = Status.SUCCEEDED
            pending.view.updated_at = pending.view.completed_at = now

    async def retry(
        self, delivery: Delivery, delay_s: float, *, refund_attempt: bool = False
    ) -> None:
        if (pending := self._owned(delivery, remove=True)) is not None:
            now = self.now()
            if refund_attempt:
                pending.view.job.attempts -= 1
            pending.view.job.run_at = now + delay_s
            self._schedule(pending.view, now)

    async def dead(self, delivery: Delivery, error: str) -> None:
        if (pending := self._owned(delivery, remove=True)) is not None:
            now = self.now()
            pending.view.status = Status.DEAD
            pending.view.error = error
            pending.view.updated_at = pending.view.completed_at = now

    async def heartbeat(self, delivery: Delivery) -> bool:
        if (pending := self._owned(delivery)) is None:
            return False
        pending.active_at = self.now()
        return True

    async def promote_due(self) -> int:
        now = self.now()
        promoted = 0
        while self._scheduled and self._scheduled[0][0] <= now:
            _, _, view = heappop(self._scheduled)
            self._make_ready(view, now)
            promoted += 1
        return promoted

    async def reclaim_stale(
        self, queue: str, consumer: str, *, min_idle_ms: int, count: int = 100
    ) -> list[Delivery]:
        claimed: list[Delivery] = []
        pending = self._pending.get(queue)
        if pending is None or count <= 0:
            return claimed
        now = self.now()
        min_idle_s = min_idle_ms / 1000
        for priority in _PRIORITIES:
            if (by_id := pending.get(priority)) is None:
                continue
            for entry in by_id.values():
                if now < entry.active_at + min_idle_s:
                    continue
                entry.consumer = consumer
                entry.receipt = str(next(self._sequence))
                entry.active_at = entry.view.updated_at = now
                claimed.append(entry.snapshot())
                if len(claimed) == count:
                    return claimed
        return claimed

    async def release(self, delivery: Delivery, *, refund_attempt: bool = False) -> None:
        if (pending := self._owned(delivery, remove=True)) is not None:
            now = self.now()
            if refund_attempt:
                pending.view.job.attempts -= 1
            pending.view.job.run_at = now
            self._make_ready(pending.view, now)

    async def get(self, job_id: UUID) -> JobView | None:
        view = self._jobs.get(job_id)
        return None if view is None else view.model_copy(deep=True)

    async def depth(self, queue: str) -> int:
        ready = self._ready.get(queue)
        return 0 if ready is None else sum(len(jobs) for jobs in ready.values())

    async def queues(self) -> list[str]:
        return sorted(self._known_queues)

    def _make_ready(self, view: JobView, now: float) -> None:
        view.status = Status.QUEUED
        view.updated_at = now
        job = view.job
        self._ready[job.queue][job.priority].append(view)
        if (waiters := self._waiters.pop(job.queue, None)) is not None:
            for waiter in waiters:
                if not waiter.done():
                    waiter.set_result(None)

    def _schedule(self, view: JobView, now: float) -> None:
        view.status = Status.SCHEDULED
        view.updated_at = now
        heappush(self._scheduled, (view.job.run_at, next(self._sequence), view))

    def _dequeue(self, queue: str, consumer: str) -> Delivery | None:
        if (ready := self._ready.get(queue)) is None:
            return None
        for priority in _PRIORITIES:
            if not (jobs := ready.get(priority)):
                continue
            view = jobs.popleft()
            now = self.now()
            view.job.attempts += 1
            view.status = Status.RUNNING
            view.updated_at = now
            pending = _Pending(view, str(next(self._sequence)), consumer, now)
            self._pending[queue][priority][view.job.id] = pending
            return pending.snapshot()
        return None

    def _owned(self, delivery: Delivery, *, remove: bool = False) -> _Pending | None:
        if (pending := self._pending.get(delivery.queue)) is None:
            return None
        if (by_id := pending.get(delivery.job.priority)) is None:
            return None
        entry = by_id.get(delivery.job.id)
        if entry is None or (
            entry.receipt != delivery.receipt or entry.consumer != delivery.consumer
        ):
            return None
        if remove:
            del by_id[delivery.job.id]
        return entry

    async def _wait_for_ready(self, queue: str) -> None:
        waiter: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        waiters = self._waiters[queue]
        waiters.add(waiter)
        try:
            await waiter
        finally:
            waiters.remove(waiter)
            if not waiters and self._waiters.get(queue) is waiters:
                del self._waiters[queue]
