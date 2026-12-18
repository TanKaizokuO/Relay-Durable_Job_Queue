import asyncio
from collections.abc import Iterator
from heapq import heapify, heappop, heappush
from itertools import count

from relay.jobs import Delivery, Priority
from relay.resilience import Backoff, is_transient, note_transient
from relay.worker import Worker

_RANK = {Priority.HIGH: 0, Priority.NORMAL: 1, Priority.LOW: 2}

_Held = tuple[int, float, int, Delivery]


class PriorityDispatcher:
    """Bound local reservations and execute their highest-priority jobs first.

    Every delivery this process holds, waiting or running, stays leased until it
    is settled. A transient Redis or PostgreSQL error is logged and retried with
    a capped backoff; any other error ends the loop.
    """

    def __init__(
        self,
        worker: Worker,
        *,
        concurrency: int = 8,
        prefetch: int = 32,
        backoff: Backoff | None = None,
    ) -> None:
        if concurrency < 1 or prefetch < 1:
            raise ValueError("concurrency and prefetch must be positive")
        self.worker = worker
        self.concurrency = concurrency
        self.prefetch = prefetch
        self._backoff = backoff if backoff is not None else Backoff()

    async def _fill(self, heap: list[_Held], sequence: Iterator[int], stop: asyncio.Event) -> None:
        # Nonblocking reads let the heap order a complete prefetch batch.
        while len(heap) < self.prefetch and not stop.is_set():
            delivery = await self.worker.broker.dequeue(self.worker.queue, self.worker.consumer)
            if delivery is None:
                break
            heappush(
                heap,
                (_RANK[delivery.job.priority], delivery.job.run_at, next(sequence), delivery),
            )

    async def _heartbeat_held(self, heap: list[_Held]) -> None:
        """Refresh every held lease and drop the ones another consumer has taken."""
        lost = [entry for entry in heap if not await self.worker.broker.heartbeat(entry[3])]
        if lost:
            heap[:] = [entry for entry in heap if entry not in lost]
            heapify(heap)

    async def _start(
        self, heap: list[_Held], running: set[asyncio.Task[None]], stop: asyncio.Event
    ) -> None:
        while heap and len(running) < self.concurrency and not stop.is_set():
            delivery = heap[0][3]
            # A lost lease means another consumer owns this job now.
            held = await self.worker.broker.heartbeat(delivery)
            heappop(heap)
            if held:
                running.add(asyncio.create_task(self.worker.process(delivery)))

    async def run(self, stop: asyncio.Event) -> None:
        heap: list[_Held] = []
        sequence = count()
        running: set[asyncio.Task[None]] = set()

        async def wait_for_stop() -> None:
            await stop.wait()

        stopped = asyncio.create_task(wait_for_stop())
        loop = asyncio.get_running_loop()
        last_beat = loop.time()
        resume_at = 0.0
        try:
            while not stop.is_set():
                if loop.time() >= resume_at:
                    try:
                        await self._fill(heap, sequence, stop)
                        # Held deliveries are leased too: keep them alive while they wait.
                        if heap and loop.time() - last_beat >= self.worker.heartbeat_s:
                            await self._heartbeat_held(heap)
                            last_beat = loop.time()
                        await self._start(heap, running, stop)
                    except Exception as exc:
                        if not is_transient(exc):
                            raise
                        delay = self._backoff.next_delay()
                        note_transient("dispatcher", exc, delay)
                        resume_at = loop.time() + delay
                    else:
                        self._backoff.reset()

                if stop.is_set():
                    break
                # Poll for new work while handlers run or the queue is empty; during a
                # backoff only wait for a finished handler or for shutdown.
                remaining = resume_at - loop.time()
                timeout = remaining if remaining > 0 else 0.1
                done, _ = await asyncio.wait(
                    {*running, stopped}, timeout=timeout, return_when=asyncio.FIRST_COMPLETED
                )
                for task in done:
                    if task is not stopped:
                        running.remove(task)
                        self._collect(task)
        finally:
            stopped.cancel()
            await asyncio.gather(stopped, return_exceptions=True)
            try:
                for _, _, _, delivery in heap:
                    try:
                        # Never started: give the attempt back along with the job.
                        await self.worker.broker.release(delivery, refund_attempt=True)
                    except Exception as exc:
                        # The lease expires and the reaper returns the job instead.
                        if not is_transient(exc):
                            raise
                        note_transient("dispatcher shutdown", exc)
            finally:
                if running:
                    for result in await asyncio.gather(*running, return_exceptions=True):
                        if isinstance(result, Exception):
                            self._tolerate(result)
                        elif isinstance(result, BaseException):
                            raise result

    def _collect(self, task: asyncio.Task[None]) -> None:
        exc = task.exception()
        if isinstance(exc, Exception):
            self._tolerate(exc)
        elif exc is not None:
            raise exc

    @staticmethod
    def _tolerate(exc: Exception) -> None:
        # The job stays leased and unacknowledged; the reaper recovers it, and the
        # completion row turns a rerun of finished work into a no-op.
        if not is_transient(exc):
            raise exc
        note_transient("job", exc)
