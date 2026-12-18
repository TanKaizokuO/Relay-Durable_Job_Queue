import asyncio
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass

from relay.broker import Broker
from relay.jobs import Delivery, Job, Status
from relay.ports import CompletionStore, DeadLetterStore, MetricsSink
from relay.resilience import (
    Backoff,
    InfrastructureError,
    guarded,
    is_transient,
    log,
    note_transient,
)
from relay.retry import ExponentialBackoff, RetryPolicy

Handler = Callable[[Job], Awaitable[None]]


class Worker:
    def __init__(
        self,
        broker: Broker,
        handler: Handler,
        *,
        consumer: str,
        queue: str = "default",
        retry_policies: Mapping[str, RetryPolicy] | None = None,
        timeout: float = 30.0,
        heartbeat_s: float | None = None,
        completions: CompletionStore | None = None,
        dead_letters: DeadLetterStore | None = None,
        metrics: MetricsSink | None = None,
        infra_backoff: Backoff | None = None,
    ) -> None:
        self.broker = broker
        self.consumer = consumer
        self.queue = queue
        self._handler = handler
        self._retry_policies = retry_policies if retry_policies is not None else {}
        self._default_retry = ExponentialBackoff()
        self._timeout = timeout
        self._heartbeat_s = timeout / 3 if heartbeat_s is None else heartbeat_s
        self._completions = completions
        self._dead_letters = dead_letters
        self._metrics = metrics
        self._infra_backoff = infra_backoff if infra_backoff is not None else Backoff()

    @property
    def heartbeat_s(self) -> float:
        return self._heartbeat_s

    async def run_one(self) -> bool:
        return await self._run_one(block_ms=0)

    async def run_forever(
        self, stop: asyncio.Event, *, poll_ms: int = 500, backoff: Backoff | None = None
    ) -> None:
        backoff = backoff if backoff is not None else Backoff()

        async def step() -> None:
            processed = await self._run_one(block_ms=poll_ms)
            if not processed and poll_ms == 0:
                await asyncio.sleep(0)

        while not stop.is_set():
            await guarded("worker", stop, backoff, step)

    async def _run_one(self, *, block_ms: int) -> bool:
        delivery = await self.broker.dequeue(self.queue, self.consumer, block_ms=block_ms)
        if delivery is None:
            return False
        await self.process(delivery)
        return True

    async def process(self, delivery: Delivery) -> None:
        job = delivery.job
        if self._metrics is not None:
            try:
                self._metrics.set_depth(delivery.queue, await self.broker.depth(delivery.queue))
            except Exception as exc:
                # A gauge is not worth losing the lease over.
                if not is_transient(exc):
                    raise
                note_transient("worker depth gauge", exc)

        task = asyncio.current_task()
        cancellations = task.cancelling() if task is not None else 0
        failure: Exception | None = None
        executed = False
        run = _Run()
        async with asyncio.TaskGroup() as group:
            heartbeat = group.create_task(self._heartbeat(delivery))
            try:
                executed = await asyncio.wait_for(self._execute(job, run), timeout=self._timeout)
            except Exception as exc:
                failure = exc
            finally:
                heartbeat.cancel()

        # On Python 3.11 wait_for can return a result concurrent with cancellation.
        if task is not None and task.cancelling() > cancellations:
            raise asyncio.CancelledError

        if failure is not None:
            if run.is_outage(failure):
                await self._defer(delivery, failure)
            else:
                await self._fail(delivery, failure)
            return
        self._infra_backoff.reset()

        await self.broker.ack(delivery)
        if executed and self._metrics is not None:
            latency = max(0.0, self.broker.now() - job.created_at)
            self._metrics.job_finished(delivery.queue, Status.SUCCEEDED, latency)

    async def _execute(self, job: Job, run: "_Run") -> bool:
        async def effect() -> None:
            run.entered = True
            try:
                await self._handler(job)
            except Exception as exc:
                run.error = exc
                raise

        if self._completions is not None:
            return await self._completions.execute_once(job, effect)
        await effect()
        return True

    async def _heartbeat(self, delivery: Delivery) -> None:
        warned = False
        while True:
            await asyncio.sleep(self._heartbeat_s)
            try:
                held = await self.broker.heartbeat(delivery)
            except Exception as exc:
                # Keep the handler running; the next beat renews the lease if it is still ours.
                if not is_transient(exc):
                    raise
                note_transient("heartbeat", exc, self._heartbeat_s)
                continue
            if not held and not warned:
                warned = True
                log.warning("lost the lease on job %s while it was running", delivery.job.id)

    async def _defer(self, delivery: Delivery, outage: Exception) -> None:
        """Put the job back after a delay without charging it an attempt."""
        delay = self._infra_backoff.next_delay()
        note_transient(f"job {delivery.job.id}: Relay's own backend failed", outage, delay)
        await self.broker.retry(delivery, delay, refund_attempt=True)

    async def _fail(self, delivery: Delivery, failure: Exception) -> None:
        job = delivery.job
        queue = delivery.queue
        if job.attempts >= job.max_attempts:
            error = str(failure) or type(failure).__name__
            # List it first: if the row cannot be written the job stays leased and the
            # reaper finishes the job, instead of leaving a dead job missing from /dlq.
            if self._dead_letters is not None:
                await self._dead_letters.add(job, error)
            await self.broker.dead(delivery, error)
            if self._metrics is not None:
                self._metrics.job_dead(queue)
        else:
            policy = self._retry_policies.get(queue, self._default_retry)
            await self.broker.retry(delivery, policy.delay(job.attempts))
            if self._metrics is not None:
                self._metrics.job_retried(queue)


@dataclass
class _Run:
    """What one execution did, so an outage can be told from a failed handler.

    Only an error the handler itself raised counts against the job, however much it
    looks like an outage (a refused connection to some outside service, say). An
    error that came out of the completion store without passing through the
    handler is Relay's own backend failing: a database error, a lost connection,
    a pool that gave no connection before the handler started.
    """

    entered: bool = False
    error: Exception | None = None

    def is_outage(self, failure: Exception) -> bool:
        if failure is self.error:
            return False
        if isinstance(failure, InfrastructureError):
            return True
        if isinstance(failure, TimeoutError):
            return not self.entered
        return is_transient(failure)
