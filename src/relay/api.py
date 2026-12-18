from math import ceil
from typing import Annotated
from uuid import UUID, uuid5

from fastapi import FastAPI, Header, HTTPException, Response
from prometheus_client import CONTENT_TYPE_LATEST
from pydantic import BaseModel, Field

from relay.broker import Broker
from relay.jobs import Job, Priority, Status
from relay.ports import DeadLetterStore, Deduper, Limiter, MetricsSink

_REPLAY_NAMESPACE = UUID("6f1f3f0e-7b5c-4a53-9a55-0a1d5c1d4e11")


class _JobRequest(BaseModel):
    queue: str = "default"
    priority: Priority = Priority.NORMAL
    payload: dict[str, object] = Field(default_factory=dict)
    idempotency_key: str | None = None
    delay_s: float = Field(default=0.0, ge=0.0, allow_inf_nan=False)
    max_attempts: int = Field(default=5, ge=1)


class _JobId(BaseModel):
    id: UUID


class _Submission(_JobId):
    duplicate: bool


class _JobStatus(BaseModel):
    id: UUID
    status: Status
    attempts: int
    error: str | None
    created_at: float
    completed_at: float | None


class _DeadLetter(BaseModel):
    id: UUID
    error: str
    failed_at: float
    replayed_at: float | None


def create_app(
    broker: Broker,
    *,
    deduper: Deduper | None = None,
    limiter: Limiter | None = None,
    rate: float = 200.0,
    burst: int = 400,
    dead_letters: DeadLetterStore | None = None,
    metrics: MetricsSink | None = None,
) -> FastAPI:
    app = FastAPI(title="Relay")

    async def enqueue(job: Job) -> None:
        await broker.enqueue(job)
        if metrics is not None:
            metrics.job_enqueued(job.queue)
            metrics.set_depth(job.queue, await broker.depth(job.queue))

    @app.post("/jobs", status_code=202)
    async def post_job(
        request: _JobRequest, x_client_id: Annotated[str | None, Header()] = None
    ) -> _Submission:
        if limiter is not None:
            key = f"{request.queue}:{x_client_id or 'anon'}"
            decision = await limiter.allow(key, rate=rate, burst=burst)
            if not decision.allowed:
                raise HTTPException(
                    status_code=429,
                    detail="Rate limit exceeded",
                    headers={"Retry-After": str(ceil(decision.retry_after))},
                )

        now = broker.now()
        job = Job(
            queue=request.queue,
            priority=request.priority,
            payload=request.payload,
            idempotency_key=request.idempotency_key,
            max_attempts=request.max_attempts,
            created_at=now,
            run_at=now + request.delay_s,
        )
        if deduper is not None and job.idempotency_key is not None:
            existing_id = await deduper.claim(job.idempotency_key, job.id)
            if existing_id != job.id:
                if await broker.get(existing_id) is not None:
                    return _Submission(id=existing_id, duplicate=True)
                # The request that claimed the key may have failed before its job reached
                # the broker. Enqueue under the claimed ID: enqueueing is idempotent per ID,
                # so a request racing the first one still yields exactly one job.
                await enqueue(job.model_copy(update={"id": existing_id}))
                return _Submission(id=existing_id, duplicate=False)

        await enqueue(job)
        return _Submission(id=job.id, duplicate=False)

    @app.get("/jobs/{job_id}")
    async def get_job(job_id: UUID) -> _JobStatus:
        view = await broker.get(job_id)
        if view is None:
            raise HTTPException(status_code=404, detail="Job not found")
        return _JobStatus(
            id=view.job.id,
            status=view.status,
            attempts=view.job.attempts,
            error=view.error,
            created_at=view.job.created_at,
            completed_at=view.completed_at,
        )

    @app.get("/dlq")
    async def list_dead_letters() -> list[_DeadLetter]:
        if dead_letters is None:
            raise HTTPException(status_code=404, detail="Dead-letter store not configured")
        return [
            _DeadLetter(
                id=letter.job.id,
                error=letter.error,
                failed_at=letter.failed_at,
                replayed_at=letter.replayed_at,
            )
            for letter in await dead_letters.list()
        ]

    @app.post("/dlq/{job_id}/replay", status_code=202)
    async def replay_dead_letter(job_id: UUID) -> _JobId:
        if dead_letters is None:
            raise HTTPException(status_code=404, detail="Dead-letter store not configured")
        letter = await dead_letters.get(job_id)
        if letter is None:
            raise HTTPException(status_code=404, detail="Dead letter not found")
        if letter.replayed_at is not None:
            raise HTTPException(status_code=409, detail="Dead letter already replayed")

        # The replay's ID is derived from the letter and the letter is marked only after the
        # enqueue succeeded. A failed enqueue leaves the letter replayable, and requests that
        # race each other enqueue the same job once (enqueueing is idempotent per ID).
        now = broker.now()
        replayed = letter.job.model_copy(
            update={
                "id": uuid5(_REPLAY_NAMESPACE, str(job_id)),
                "attempts": 0,
                "created_at": now,
                "run_at": now,
            }
        )
        await enqueue(replayed)
        if not await dead_letters.mark_replayed(job_id):
            raise HTTPException(status_code=409, detail="Dead letter already replayed")
        return _JobId(id=replayed.id)

    @app.get("/metrics", response_class=Response)
    def render_metrics() -> Response:
        if metrics is None:
            raise HTTPException(status_code=404, detail="Metrics not configured")
        return Response(metrics.render(), media_type=CONTENT_TYPE_LATEST)

    @app.get("/healthz")
    def health() -> dict[str, bool]:
        return {"ok": True}

    return app
