import asyncio
import contextlib
import logging
import random
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field

import psycopg
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import ResponseError
from redis.exceptions import TimeoutError as RedisTimeoutError

log = logging.getLogger("relay")

# Redis answers these while it is starting or has lost the consumer group.
_RECOVERABLE_REDIS_REPLIES = ("NOGROUP", "LOADING", "MASTERDOWN")


class InfrastructureError(Exception):
    """Relay's own backend failed while it handled a job, not the job itself.

    The completion store raises this for its own failures (an unreachable database,
    a connection lost mid-transaction), so the worker can tell them apart from
    errors raised by the job's handler. The original error is the ``__cause__``.
    """


def is_transient(exc: BaseException) -> bool:
    """Return whether the error comes from an unreachable or restarting backend.

    Anything else (a bug in a handler, a broker or a loop) must surface instead
    of being retried forever.
    """
    if isinstance(exc, ConnectionError | RedisConnectionError | RedisTimeoutError):
        return True
    if isinstance(exc, psycopg.OperationalError):
        return True
    return isinstance(exc, ResponseError) and any(
        marker in str(exc) for marker in _RECOVERABLE_REDIS_REPLIES
    )


@dataclass
class Backoff:
    """Exponential delay with a cap; ``reset`` after any success."""

    base_s: float = 0.5
    cap_s: float = 10.0
    jitter: float = 0.2
    failures: int = field(default=0, init=False)

    def next_delay(self) -> float:
        delay = min(self.cap_s, self.base_s * 2.0**self.failures)
        self.failures += 1
        return delay * (1 - self.jitter * random.random())

    def reset(self) -> None:
        self.failures = 0


async def sleep_or_stop(stop: asyncio.Event, seconds: float) -> None:
    """Sleep for ``seconds`` but return at once when ``stop`` is set."""
    with contextlib.suppress(TimeoutError):
        await asyncio.wait_for(stop.wait(), timeout=seconds)


def note_transient(name: str, exc: BaseException, delay_s: float | None = None) -> None:
    """Log a transient error; without a delay the reaper is what recovers the work."""
    outcome = (
        "the reaper will recover the job" if delay_s is None else f"retrying in {delay_s:.1f}s"
    )
    log.warning("%s: transient %s: %s; %s", name, type(exc).__name__, exc, outcome)


async def guarded(
    name: str, stop: asyncio.Event, backoff: Backoff, step: Callable[[], Awaitable[object]]
) -> bool:
    """Run one loop step; on a transient error log it and back off.

    Returns True when the step succeeded. Other exceptions propagate. The backoff
    sleep ends early when ``stop`` is set, so shutdown stays prompt.
    """
    try:
        await step()
    except Exception as exc:
        if not is_transient(exc):
            raise
        delay = backoff.next_delay()
        note_transient(name, exc, delay)
        await sleep_or_stop(stop, delay)
        return False
    backoff.reset()
    return True
