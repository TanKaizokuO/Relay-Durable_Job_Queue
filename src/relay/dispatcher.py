import asyncio
from heapq import heapify, heappop, heappush
from itertools import count

from relay.jobs import Delivery, Priority
from relay.worker import Worker

_RANK = {Priority.HIGH: 0, Priority.NORMAL: 1, Priority.LOW: 2}

_Held = tuple[int, float, int, Delivery]


class PriorityDispatcher:
    """Bound local reservations and execute their highest-priority jobs first."""

    def __init__(self, worker: Worker, *, concurrency: int = 8, prefetch: int = 32) -> None:
        if concurrency < 1 or prefetch < 1:
            raise ValueError("concurrency and prefetch must be positive")
        self.worker = worker
        self.concurrency = concurrency
        self.prefetch = prefetch

    async def _heartbeat_held(self, heap: list[_Held]) -> None:
        """Refresh every held lease and drop the ones another consumer has taken."""
        lost = [entry for entry in heap if not await self.worker.broker.heartbeat(entry[3])]
        if lost:
            heap[:] = [entry for entry in heap if entry not in lost]
            heapify(heap)

    async def run(self, stop: asyncio.Event) -> None:
        heap: list[_Held] = []
        sequence = count()
        running: set[asyncio.Task[None]] = set()

        async def wait_for_stop() -> None:
            await stop.wait()

        stopped = asyncio.create_task(wait_for_stop())
        loop = asyncio.get_running_loop()
        last_beat = loop.time()
        try:
            while not stop.is_set():
                # Nonblocking reads let the heap order a complete prefetch batch.
                while len(heap) < self.prefetch and not stop.is_set():
                    delivery = await self.worker.broker.dequeue(
                        self.worker.queue, self.worker.consumer
                    )
                    if delivery is None:
                        break
                    heappush(
                        heap,
                        (
                            _RANK[delivery.job.priority],
                            delivery.job.run_at,
                            next(sequence),
                            delivery,
                        ),
                    )

                # Held deliveries are leased too: keep them alive while they wait.
                if heap and loop.time() - last_beat >= self.worker.heartbeat_s:
                    await self._heartbeat_held(heap)
                    last_beat = loop.time()

                while heap and len(running) < self.concurrency and not stop.is_set():
                    _, _, _, delivery = heappop(heap)
                    # A lost lease means another consumer owns this job now.
                    if await self.worker.broker.heartbeat(delivery):
                        running.add(asyncio.create_task(self.worker.process(delivery)))

                if stop.is_set():
                    break
                # Poll for new work while handlers run or the queue is empty.
                done, _ = await asyncio.wait(
                    {*running, stopped}, timeout=0.1, return_when=asyncio.FIRST_COMPLETED
                )
                for task in done:
                    if task is not stopped:
                        running.remove(task)
                        task.result()
        finally:
            stopped.cancel()
            await asyncio.gather(stopped, return_exceptions=True)
            try:
                for _, _, _, delivery in heap:
                    # Never started: give the attempt back along with the job.
                    await self.worker.broker.release(delivery, refund_attempt=True)
            finally:
                if running:
                    await asyncio.gather(*running)
