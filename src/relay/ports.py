from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Protocol
from uuid import UUID

from relay.jobs import Job


@dataclass(frozen=True)
class RateDecision:
    allowed: bool
    retry_after: float
    remaining: float


@dataclass(frozen=True)
class DeadLetter:
    job: Job
    error: str
    failed_at: float
    replayed_at: float | None


class Deduper(Protocol):
    async def claim(self, key: str, job_id: UUID) -> UUID:
        """Return the job ID that first claimed the key."""
        ...


class Limiter(Protocol):
    async def allow(self, key: str, *, rate: float, burst: int, cost: int = 1) -> RateDecision: ...


class CompletionStore(Protocol):
    async def execute_once(self, job: Job, effect: Callable[[], Awaitable[None]]) -> bool:
        """Run the effect and record completion atomically, or return False if already done.

        Whatever the effect raises propagates unchanged. A failure of the store itself
        must be raised as ``InfrastructureError`` so it is not mistaken for the effect's.
        """
        ...

    async def is_complete(self, job: Job) -> bool:
        """Return whether the job's completion was recorded."""
        ...


class DeadLetterStore(Protocol):
    async def add(self, job: Job, error: str) -> None: ...

    async def get(self, job_id: UUID) -> DeadLetter | None: ...

    async def list(self, limit: int = 100) -> list[DeadLetter]: ...

    async def mark_replayed(self, job_id: UUID) -> bool:
        """Mark a known letter replayed for the first time; return whether it changed."""
        ...


class MetricsSink(Protocol):
    def job_enqueued(self, queue: str) -> None: ...

    def job_finished(self, queue: str, status: str, latency_s: float | None) -> None: ...

    def job_retried(self, queue: str) -> None: ...

    def job_dead(self, queue: str) -> None: ...

    def set_depth(self, queue: str, depth: int) -> None: ...

    def render(self) -> bytes: ...
