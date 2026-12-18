"""A failure of Relay's own backends must not cost a job an attempt or kill it.

The line: whatever the user's handler raises, including a connection error to an
outside service, is a failed attempt. Whatever the completion store, the
dead-letter store or the broker raise on their own is an outage: the attempt is
given back and the job runs again after a delay.
"""

import asyncio
from collections.abc import Awaitable, Callable

import psycopg
import pytest
from redis.exceptions import ConnectionError as RedisConnectionError

from relay.broker import MemoryBroker
from relay.jobs import Job, Status
from relay.memory import InMemoryStore
from relay.reaper import Reaper
from relay.resilience import Backoff, InfrastructureError
from relay.worker import Worker


class Clock:
    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


class DownStore(InMemoryStore):
    """A completion store whose database is unreachable before the handler can run."""

    def __init__(self, error: Exception) -> None:
        super().__init__()
        self.error = error
        self.calls = 0

    async def execute_once(self, job: Job, effect: Callable[[], Awaitable[None]]) -> bool:
        self.calls += 1
        raise self.error


class CommitFailsStore(InMemoryStore):
    """Runs the effect, then fails to commit it, as a restarting database does."""

    async def execute_once(self, job: Job, effect: Callable[[], Awaitable[None]]) -> bool:
        await effect()
        raise psycopg.OperationalError("the database is restarting")


class SlowStore(InMemoryStore):
    """Never hands out a connection, like an exhausted pool while the database is down."""

    async def execute_once(self, job: Job, effect: Callable[[], Awaitable[None]]) -> bool:
        await asyncio.Event().wait()
        return True


def _worker(
    broker: MemoryBroker,
    handler: Callable[[Job], Awaitable[None]],
    store: InMemoryStore,
    **kwargs: object,
) -> Worker:
    return Worker(
        broker,
        handler,
        consumer="w",
        completions=store,
        dead_letters=store,
        **kwargs,  # type: ignore[arg-type]
    )


async def _never_called(_: Job) -> None:
    raise AssertionError("the handler must not run while the store is down")


@pytest.mark.parametrize(
    "error",
    [
        psycopg.OperationalError("connection refused"),
        InfrastructureError("the database went away"),
        ConnectionError("reset"),
    ],
)
async def test_store_outage_before_the_handler_keeps_the_job_and_the_attempt(
    error: Exception,
) -> None:
    clock = Clock()
    broker = MemoryBroker(clock)
    store = DownStore(error)
    job = Job(created_at=clock.now, run_at=clock.now, max_attempts=1)
    await broker.enqueue(job)
    worker = _worker(broker, _never_called, store)

    for _ in range(5):
        assert await worker.run_one()
        view = await broker.get(job.id)
        assert view is not None and view.status is Status.SCHEDULED
        # The attempt was given back and the job waits instead of retrying at once.
        assert view.job.attempts == 0
        assert view.job.run_at > clock.now
        assert await store.get(job.id) is None
        assert await broker.dequeue("default", "w") is None
        clock.now = view.job.run_at
        assert await broker.promote_due() == 1


async def test_deferral_delay_grows_and_resets_after_a_success() -> None:
    clock = Clock()
    broker = MemoryBroker(clock)
    store = DownStore(psycopg.OperationalError("down"))
    job = Job(created_at=clock.now, run_at=clock.now)
    await broker.enqueue(job)
    backoff = Backoff(base_s=1.0, cap_s=8.0, jitter=0.0)
    worker = _worker(broker, _never_called, store, infra_backoff=backoff)

    delays = []
    for _ in range(5):
        assert await worker.run_one()
        view = await broker.get(job.id)
        assert view is not None
        delays.append(view.job.run_at - clock.now)
        clock.now = view.job.run_at
        await broker.promote_due()
    assert delays == [1.0, 2.0, 4.0, 8.0, 8.0]

    async def noop(_: Job) -> None:
        pass

    healthy = _worker(broker, noop, InMemoryStore(), infra_backoff=backoff)
    assert await healthy.run_one()
    assert backoff.failures == 0


async def test_commit_failure_after_the_effect_is_an_outage_not_a_failed_attempt() -> None:
    clock = Clock()
    broker = MemoryBroker(clock)
    store = CommitFailsStore()
    job = Job(created_at=clock.now, run_at=clock.now, max_attempts=1)
    await broker.enqueue(job)
    ran: list[int] = []

    async def handler(_: Job) -> None:
        ran.append(1)

    assert await _worker(broker, handler, store).run_one()
    view = await broker.get(job.id)
    assert view is not None and view.status is Status.SCHEDULED
    assert view.job.attempts == 0
    assert await store.get(job.id) is None


@pytest.mark.parametrize(
    "error",
    [
        ConnectionError("payment provider refused the connection"),
        psycopg.OperationalError("the customer's own database is down"),
        RedisConnectionError("the customer's cache is down"),
        RuntimeError("bug"),
    ],
)
async def test_handler_errors_are_failed_attempts_even_when_they_look_like_outages(
    error: Exception,
) -> None:
    clock = Clock()
    broker = MemoryBroker(clock)
    store = InMemoryStore()
    job = Job(created_at=clock.now, run_at=clock.now, max_attempts=2)
    await broker.enqueue(job)

    async def handler(_: Job) -> None:
        raise error

    worker = _worker(broker, handler, store)
    assert await worker.run_one()
    view = await broker.get(job.id)
    assert view is not None and view.status is Status.SCHEDULED
    assert view.job.attempts == 1
    clock.now = view.job.run_at
    await broker.promote_due()
    assert await worker.run_one()
    view = await broker.get(job.id)
    assert view is not None and view.status is Status.DEAD
    letter = await store.get(job.id)
    assert letter is not None and letter.error == str(error)


async def test_handler_error_without_a_completion_store_is_a_failed_attempt() -> None:
    clock = Clock()
    broker = MemoryBroker(clock)
    job = Job(created_at=clock.now, run_at=clock.now, max_attempts=1)
    await broker.enqueue(job)

    async def handler(_: Job) -> None:
        raise ConnectionError("outside service")

    assert await Worker(broker, handler, consumer="w").run_one()
    view = await broker.get(job.id)
    assert view is not None and view.status is Status.DEAD


async def test_timeout_while_waiting_for_the_store_is_an_outage_but_a_slow_handler_is_not() -> None:
    clock = Clock()
    broker = MemoryBroker(clock)
    waiting = Job(created_at=clock.now, run_at=clock.now, max_attempts=1)
    await broker.enqueue(waiting)
    assert await _worker(broker, _never_called, SlowStore(), timeout=0.02).run_one()
    view = await broker.get(waiting.id)
    assert view is not None and view.status is Status.SCHEDULED and view.job.attempts == 0

    slow = Job(created_at=clock.now, run_at=clock.now, max_attempts=1, queue="slow")
    await broker.enqueue(slow)

    async def hangs(_: Job) -> None:
        await asyncio.Event().wait()

    worker = _worker(broker, hangs, InMemoryStore(), queue="slow", timeout=0.02)
    assert await worker.run_one()
    view = await broker.get(slow.id)
    assert view is not None and view.status is Status.DEAD


class AckDownBroker(MemoryBroker):
    def __init__(self, clock: Callable[[], float]) -> None:
        super().__init__(clock)
        self.down = True

    async def ack(self, delivery: object) -> None:
        if self.down:
            raise RedisConnectionError("redis restarted")
        await super().ack(delivery)  # type: ignore[arg-type]


async def test_lost_ack_on_the_final_attempt_reruns_as_a_noop_and_is_not_dead_lettered() -> None:
    clock = Clock()
    broker = AckDownBroker(clock)
    store = InMemoryStore()
    job = Job(created_at=clock.now, run_at=clock.now, max_attempts=1)
    await broker.enqueue(job)
    effects: list[str] = []

    async def handler(_: Job) -> None:
        effects.append("charged")

    worker = _worker(broker, handler, store)
    with pytest.raises(RedisConnectionError):
        await worker.run_one()
    assert effects == ["charged"]

    clock.now += 60
    broker.down = False
    reaper = Reaper(broker, ["default"], min_idle_ms=30_000, dead_letters=store, completions=store)
    assert await reaper.run_once() == 1
    view = await broker.get(job.id)
    assert view is not None and view.status is Status.SUCCEEDED
    assert await store.get(job.id) is None
    assert effects == ["charged"]


async def test_reaper_still_dead_letters_a_lost_final_attempt_that_never_completed() -> None:
    clock = Clock()
    broker = MemoryBroker(clock)
    store = InMemoryStore()
    job = Job(created_at=clock.now, run_at=clock.now, max_attempts=1)
    await broker.enqueue(job)
    assert await broker.dequeue("default", "gone") is not None
    clock.now += 60
    reaper = Reaper(broker, ["default"], min_idle_ms=30_000, dead_letters=store, completions=store)
    assert await reaper.run_once() == 1
    view = await broker.get(job.id)
    assert view is not None and view.status is Status.DEAD
    assert await store.get(job.id) is not None


async def test_retry_can_give_the_attempt_back() -> None:
    clock = Clock()
    broker = MemoryBroker(clock)
    job = Job(created_at=clock.now, run_at=clock.now)
    await broker.enqueue(job)
    delivery = await broker.dequeue("default", "w")
    assert delivery is not None and delivery.job.attempts == 1
    await broker.retry(delivery, 3.0, refund_attempt=True)
    view = await broker.get(job.id)
    assert view is not None and view.status is Status.SCHEDULED
    assert (view.job.attempts, view.job.run_at) == (0, clock.now + 3.0)
