import asyncio
from collections.abc import Sequence

from relay.broker import Broker
from relay.ports import CompletionStore, DeadLetterStore, MetricsSink
from relay.resilience import Backoff, guarded, sleep_or_stop


class Reaper:
    def __init__(
        self,
        broker: Broker,
        queues: Sequence[str] | None = None,
        *,
        consumer: str = "reaper",
        min_idle_ms: int = 30000,
        dead_letters: DeadLetterStore | None = None,
        completions: CompletionStore | None = None,
        metrics: MetricsSink | None = None,
        backoff: Backoff | None = None,
    ) -> None:
        self._broker = broker
        # None means every queue the broker knows, looked up on each pass.
        self._queues = queues
        self._consumer = consumer
        self._min_idle_ms = min_idle_ms
        self._dead_letters = dead_letters
        self._completions = completions
        self._metrics = metrics
        self._backoff = backoff if backoff is not None else Backoff()

    async def run_once(self) -> int:
        handled = 0
        queues = await self._broker.queues() if self._queues is None else self._queues
        for queue in queues:
            deliveries = await self._broker.reclaim_stale(
                queue, self._consumer, min_idle_ms=self._min_idle_ms
            )
            for delivery in deliveries:
                job = delivery.job
                if self._completions is not None and await self._completions.is_complete(job):
                    # The effect committed but the acknowledgement was lost, for example in a
                    # Redis restart; finish the job instead of dead-lettering finished work.
                    await self._broker.ack(delivery)
                elif job.attempts >= job.max_attempts:
                    error = "worker lost while processing final attempt"
                    if self._dead_letters is not None:
                        await self._dead_letters.add(job, error)
                    await self._broker.dead(delivery, error)
                    if self._metrics is not None:
                        self._metrics.job_dead(delivery.queue)
                else:
                    await self._broker.release(delivery)
                handled += 1
        return handled

    async def run_forever(self, stop: asyncio.Event, interval_s: float = 5.0) -> None:
        while not stop.is_set():
            if await guarded("reaper", stop, self._backoff, self.run_once):
                await sleep_or_stop(stop, interval_s)
