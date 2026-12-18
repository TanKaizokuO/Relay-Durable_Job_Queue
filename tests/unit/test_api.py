import asyncio
from uuid import UUID, uuid4

import httpx
import pytest
from fastapi import FastAPI

from relay.api import create_app
from relay.broker import MemoryBroker
from relay.jobs import Job, JobView, Priority, Status
from relay.memory import InMemoryDeduper, InMemoryLimiter, InMemoryStore, RecordingMetrics


def _client(app: FastAPI) -> httpx.AsyncClient:
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://relay")


async def test_duplicate_key_returns_original_id_without_enqueuing_again() -> None:
    broker = MemoryBroker()
    metrics = RecordingMetrics()
    async with _client(create_app(broker, deduper=InMemoryDeduper(), metrics=metrics)) as client:
        first = await client.post(
            "/jobs", json={"idempotency_key": "same-key", "payload": {"message": "original"}}
        )
        duplicate = await client.post(
            "/jobs", json={"idempotency_key": "same-key", "payload": {"message": "replacement"}}
        )

    assert first.status_code == duplicate.status_code == 202
    job_id = first.json()["id"]
    assert first.json() == {"id": job_id, "duplicate": False}
    assert duplicate.json() == {"id": job_id, "duplicate": True}
    delivery = await broker.dequeue("default", "test")
    assert delivery is not None and delivery.job.id == UUID(job_id)
    assert delivery.job.payload == {"message": "original"}
    assert await broker.dequeue("default", "test") is None
    assert metrics.calls.count(("job_enqueued", "default")) == 1


async def test_rate_limit_is_scoped_by_queue_and_client_and_returns_retry_after() -> None:
    now = 100.0
    broker = MemoryBroker(clock=lambda: now)
    limiter = InMemoryLimiter(clock=lambda: now)
    async with _client(create_app(broker, limiter=limiter, rate=2.0, burst=1)) as client:
        alice = {"X-Client-Id": "alice"}
        mail = {"queue": "mail"}
        assert (await client.post("/jobs", json=mail, headers=alice)).status_code == 202
        now = 100.1
        denied = await client.post("/jobs", json=mail, headers=alice)
        assert denied.status_code == 429
        assert denied.headers["Retry-After"] == "1"
        assert await broker.depth("mail") == 1
        assert (await client.post("/jobs", json=mail)).status_code == 202
        assert (await client.post("/jobs", json=mail)).status_code == 429
        other_queue = await client.post("/jobs", json={"queue": "images"}, headers=alice)
        assert other_queue.status_code == 202
        now = 100.5
        assert (await client.post("/jobs", json=mail, headers=alice)).status_code == 202


async def test_dlq_replay_is_a_fresh_job_and_only_one_request_can_replay() -> None:
    broker = MemoryBroker(clock=lambda: 100.0)
    store = InMemoryStore()
    job = Job(
        queue="billing",
        priority=Priority.HIGH,
        payload={"invoice": 123},
        attempts=3,
        max_attempts=3,
        created_at=1.0,
        run_at=4.0,
    )
    await store.add(job, "invoice unavailable")
    async with _client(create_app(broker, dead_letters=store)) as client:
        before = await client.get("/dlq")
        assert before.status_code == 200
        listing = before.json()
        assert len(listing) == 1
        assert listing[0]["id"] == str(job.id)
        assert listing[0]["error"] == "invoice unavailable"
        assert listing[0]["failed_at"] is not None
        assert listing[0]["replayed_at"] is None
        assert (await client.post(f"/dlq/{uuid4()}/replay")).status_code == 404

        path = f"/dlq/{job.id}/replay"
        results = await asyncio.gather(client.post(path), client.post(path))
        replay, conflict = sorted(results, key=lambda response: response.status_code)
        assert replay.status_code == 202
        assert conflict.status_code == 409
        listing = (await client.get("/dlq")).json()
        assert listing[0]["replayed_at"] is not None

    replayed_id = UUID(replay.json()["id"])
    assert replayed_id != job.id
    assert await broker.depth("billing") == 1
    view = await broker.get(replayed_id)
    assert view is not None and view.status is Status.QUEUED
    assert view.job.attempts == 0
    assert view.job.created_at == view.job.run_at == 100.0
    assert view.job.max_attempts == 3
    assert view.job.priority is Priority.HIGH
    assert view.job.payload == {"invoice": 123}


async def test_delayed_job_uses_broker_time_and_reports_scheduled_status() -> None:
    broker = MemoryBroker(clock=lambda: 100.0)
    async with _client(create_app(broker)) as client:
        response = await client.post("/jobs", json={"delay_s": 5.5})
        assert response.status_code == 202
        job_id = response.json()["id"]
        status = await client.get(f"/jobs/{job_id}")
        assert status.status_code == 200
        assert status.json() == {
            "id": job_id,
            "status": "scheduled",
            "attempts": 0,
            "error": None,
            "created_at": 100.0,
            "completed_at": None,
        }
        assert (await client.get(f"/jobs/{uuid4()}")).status_code == 404

    view = await broker.get(UUID(job_id))
    assert view is not None and view.job.run_at == 105.5


async def test_health_is_available_without_optional_integrations() -> None:
    async with _client(create_app(MemoryBroker())) as client:
        health = await client.get("/healthz")
        assert health.status_code == 200
        assert health.json() == {"ok": True}
        assert (await client.get("/dlq")).status_code == 404
        assert (await client.post(f"/dlq/{uuid4()}/replay")).status_code == 404
        assert (await client.get("/metrics")).status_code == 404


async def test_metrics_are_served_as_prometheus_text() -> None:
    sample = 'relay_jobs_enqueued_total{queue="default"} 1\n'
    metrics = RecordingMetrics(rendered=sample.encode())
    async with _client(create_app(MemoryBroker(), metrics=metrics)) as client:
        response = await client.get("/metrics")
        assert response.status_code == 200
        assert response.headers["Content-Type"].startswith("text/plain;")
        assert response.text == sample


class _FlakyEnqueue(MemoryBroker):
    """Fails the first enqueue; optionally yields first so requests interleave."""

    def __init__(self, failures: int = 0, *, yield_first: bool = False) -> None:
        super().__init__(clock=lambda: 100.0)
        self.failures = failures
        self.yield_first = yield_first

    async def enqueue(self, job: Job) -> None:
        if self.yield_first:
            await asyncio.sleep(0)
        if self.failures > 0:
            self.failures -= 1
            raise ConnectionError("redis is restarting")
        await super().enqueue(job)

    async def get(self, job_id: UUID) -> JobView | None:
        if self.yield_first:
            await asyncio.sleep(0)
        return await super().get(job_id)


async def test_failed_enqueue_does_not_strand_the_idempotency_key() -> None:
    broker = _FlakyEnqueue(failures=1)
    metrics = RecordingMetrics()
    app = create_app(broker, deduper=InMemoryDeduper(), metrics=metrics)
    async with _client(app) as client:
        body = {"idempotency_key": "k", "payload": {"n": 1}}
        with pytest.raises(ConnectionError):
            await client.post("/jobs", json=body)
        retry = await client.post("/jobs", json=body)
        again = await client.post("/jobs", json=body)

    assert retry.status_code == again.status_code == 202
    job_id = UUID(retry.json()["id"])
    assert retry.json()["duplicate"] is False
    assert again.json() == {"id": str(job_id), "duplicate": True}
    view = await broker.get(job_id)
    assert view is not None and view.job.payload == {"n": 1}
    assert await broker.depth("default") == 1
    assert metrics.calls.count(("job_enqueued", "default")) == 1


async def test_concurrent_requests_with_one_key_enqueue_one_job_even_when_one_fails() -> None:
    broker = _FlakyEnqueue(failures=1, yield_first=True)
    app = create_app(broker, deduper=InMemoryDeduper())
    async with _client(app) as client:
        body = {"idempotency_key": "k"}
        results = await asyncio.gather(
            client.post("/jobs", json=body),
            client.post("/jobs", json=body),
            client.post("/jobs", json=body),
            return_exceptions=True,
        )
    responses = [result for result in results if isinstance(result, httpx.Response)]
    assert all(response.status_code == 202 for response in responses)
    assert responses  # at least the duplicates answered
    ids = {response.json()["id"] for response in responses}
    assert len(ids) == 1
    # Every answered request names a job that exists, and there is exactly one.
    assert await broker.get(UUID(ids.pop())) is not None
    assert await broker.depth("default") == 1


async def test_concurrent_requests_with_one_key_enqueue_one_job() -> None:
    broker = _FlakyEnqueue(yield_first=True)
    app = create_app(broker, deduper=InMemoryDeduper())
    async with _client(app) as client:
        responses = await asyncio.gather(
            *(client.post("/jobs", json={"idempotency_key": "k"}) for _ in range(5))
        )
    assert {response.json()["id"] for response in responses} == {responses[0].json()["id"]}
    assert sorted(response.json()["duplicate"] for response in responses).count(False) >= 1
    assert await broker.depth("default") == 1


async def test_failed_enqueue_leaves_the_dead_letter_replayable() -> None:
    broker = _FlakyEnqueue(failures=1)
    store = InMemoryStore()
    job = Job(queue="billing", max_attempts=3, attempts=3, created_at=1.0, run_at=1.0)
    await store.add(job, "boom")
    path = f"/dlq/{job.id}/replay"
    async with _client(create_app(broker, dead_letters=store)) as client:
        with pytest.raises(ConnectionError):
            await client.post(path)
        letter = await store.get(job.id)
        assert letter is not None and letter.replayed_at is None
        assert await broker.depth("billing") == 0

        replay = await client.post(path)
        assert replay.status_code == 202
        assert (await client.post(path)).status_code == 409

    assert await broker.depth("billing") == 1
    letter = await store.get(job.id)
    assert letter is not None and letter.replayed_at is not None


async def test_concurrent_replays_that_interleave_enqueue_one_job() -> None:
    broker = _FlakyEnqueue(yield_first=True)
    store = InMemoryStore()
    job = Job(queue="billing", max_attempts=3, attempts=3, created_at=1.0, run_at=1.0)
    await store.add(job, "boom")
    path = f"/dlq/{job.id}/replay"
    async with _client(create_app(broker, dead_letters=store)) as client:
        results = await asyncio.gather(*(client.post(path) for _ in range(4)))
    codes = sorted(response.status_code for response in results)
    assert codes == [202, 409, 409, 409]
    assert await broker.depth("billing") == 1
