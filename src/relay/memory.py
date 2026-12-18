import asyncio
import time
from collections.abc import Awaitable, Callable
from dataclasses import replace
from math import isfinite
from uuid import UUID

from relay.jobs import Job
from relay.ports import DeadLetter, RateDecision


class InMemoryStore:
    """Single-loop completion and dead-letter fake; effects must manage their own rollback."""

    def __init__(self, clock: Callable[[], float] = time.time) -> None:
        self._clock = clock
        self._completed: set[UUID] = set()
        self._in_flight: dict[UUID, asyncio.Future[None]] = {}
        self._dead_letters: dict[UUID, DeadLetter] = {}

    async def execute_once(self, job: Job, effect: Callable[[], Awaitable[None]]) -> bool:
        job_id = job.id
        while (in_flight := self._in_flight.get(job_id)) is not None:
            # A cancelled duplicate must not cancel the shared completion signal.
            await asyncio.shield(in_flight)
        if job_id in self._completed:
            return False

        finished: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        self._in_flight[job_id] = finished
        try:
            await effect()
            self._completed.add(job_id)
            return True
        finally:
            del self._in_flight[job_id]
            finished.set_result(None)

    async def is_complete(self, job: Job) -> bool:
        return job.id in self._completed

    async def add(self, job: Job, error: str) -> None:
        if job.id not in self._dead_letters:
            self._dead_letters[job.id] = DeadLetter(
                job=job.model_copy(deep=True),
                error=error,
                failed_at=self._clock(),
                replayed_at=None,
            )

    async def get(self, job_id: UUID) -> DeadLetter | None:
        letter = self._dead_letters.get(job_id)
        return None if letter is None else replace(letter, job=letter.job.model_copy(deep=True))

    async def list(self, limit: int = 100) -> list[DeadLetter]:
        if limit <= 0:
            return []
        letters = sorted(
            self._dead_letters.values(), key=lambda letter: (-letter.failed_at, letter.job.id)
        )
        return [replace(letter, job=letter.job.model_copy(deep=True)) for letter in letters[:limit]]

    async def mark_replayed(self, job_id: UUID) -> bool:
        letter = self._dead_letters.get(job_id)
        if letter is None or letter.replayed_at is not None:
            return False
        self._dead_letters[job_id] = replace(letter, replayed_at=self._clock())
        return True


class InMemoryDeduper:
    def __init__(self) -> None:
        self._claimed: dict[str, UUID] = {}

    async def claim(self, key: str, job_id: UUID) -> UUID:
        return self._claimed.setdefault(key, job_id)


class InMemoryLimiter:
    def __init__(self, clock: Callable[[], float] = time.time) -> None:
        self._clock = clock
        self._buckets: dict[str, tuple[float, float]] = {}

    async def allow(self, key: str, *, rate: float, burst: int, cost: int = 1) -> RateDecision:
        if not isfinite(rate) or rate <= 0 or burst <= 0 or cost <= 0:
            raise ValueError("rate, burst and cost must be positive; rate must be finite")
        now = self._clock()
        capacity = float(burst)
        bucket = self._buckets.get(key)
        if bucket is None:
            tokens = capacity
        else:
            tokens, last_refill = bucket
            now = max(now, last_refill)
            tokens = min(capacity, tokens + rate * (now - last_refill))

        allowed = tokens >= cost
        if allowed:
            tokens -= cost
        self._buckets[key] = (tokens, now)
        return RateDecision(allowed, 0.0 if allowed else (cost - tokens) / rate, tokens)


class RecordingMetrics:
    def __init__(self, rendered: bytes = b"") -> None:
        self.calls: list[tuple[object, ...]] = []
        self._rendered = rendered

    def job_enqueued(self, queue: str) -> None:
        self.calls.append(("job_enqueued", queue))

    def job_finished(self, queue: str, status: str, latency_s: float | None) -> None:
        self.calls.append(("job_finished", queue, status, latency_s))

    def job_retried(self, queue: str) -> None:
        self.calls.append(("job_retried", queue))

    def job_dead(self, queue: str) -> None:
        self.calls.append(("job_dead", queue))

    def set_depth(self, queue: str, depth: int) -> None:
        self.calls.append(("set_depth", queue, depth))

    def render(self) -> bytes:
        self.calls.append(("render",))
        return self._rendered
