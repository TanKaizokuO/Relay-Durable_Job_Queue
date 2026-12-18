# Relay: Durable Job Queue

[![CI](https://github.com/TanKaizokuO/Relay-Durable_Job_Queue/actions/workflows/ci.yaml/badge.svg)](https://github.com/TanKaizokuO/Relay-Durable_Job_Queue/actions/workflows/ci.yaml)

A durable background-job queue for work that must not be lost or applied twice. Jobs survive worker crashes, a retried or redelivered job does not repeat its effect, and every stage is measured.

Python 3.11 · asyncio · FastAPI · Redis Streams · PostgreSQL · Prometheus · Grafana · Locust · pytest

> **Status:** built through the planned milestones; the numbers below come from single runs on one machine (see [Benchmark](#benchmark)). The build plan is in [`PLAN.md`](PLAN.md).

## Architecture

```mermaid
flowchart LR
    client([client]) -->|POST /jobs| api[API<br/>FastAPI]
    api -->|token bucket, Lua| redis[(Redis)]
    api -->|SET NX EX idempotency| redis
    api -->|XADD per priority| streams[[Redis Streams<br/>high / normal / low]]
    scheduler[Scheduler] -->|promote due jobs| streams
    streams -->|XREADGROUP| workers[Workers x N]
    workers -->|effect + completion row<br/>one transaction| pg[(PostgreSQL<br/>completions, dead_letters)]
    workers -->|retry with backoff| sched[(scheduled<br/>sorted set)]
    sched --> scheduler
    reaper[Reaper] -->|XAUTOCLAIM idle entries| streams
    reaper -->|retries exhausted| pg
    api -->|GET /dlq, replay| pg
    api -.->|/metrics| prom[Prometheus]
    workers -.->|:9100 /metrics| prom
    prom --> grafana[Grafana]
```

Redis holds job state (streams, a sorted set for held jobs, one hash per job). PostgreSQL holds the completion rows and the dead-letter table.

## Quick start

Requires Docker. Running the app without Docker also needs [uv](https://docs.astral.sh/uv/).

```bash
git clone https://github.com/TanKaizokuO/Relay-Durable_Job_Queue.git
cd Relay-Durable_Job_Queue
docker compose up --build
```

This starts the API (<http://localhost:8000>), 4 workers running the `noop` handler, the reaper, the scheduler, Redis (AOF on), PostgreSQL, Prometheus (<http://localhost:9090>) and Grafana (<http://localhost:3000>, anonymous viewer, dashboard "Relay overview").

Enqueue and inspect a job:

```bash
curl -s -X POST localhost:8000/jobs -H 'content-type: application/json' \
  -d '{"priority": "high", "payload": {"hello": "world"}, "idempotency_key": "demo-1"}'
# {"id":"<uuid>","duplicate":false}   (repeat the call: same id, "duplicate":true)

curl -s localhost:8000/jobs/<uuid>      # status, attempts, error, created_at, completed_at
curl -s localhost:8000/dlq              # dead letters
curl -s -X POST localhost:8000/dlq/<uuid>/replay
curl -s localhost:8000/metrics | head
```

`POST /jobs` accepts `queue`, `priority` (`high`/`normal`/`low`), `payload`, `idempotency_key`, `delay_s` and `max_attempts` (default 5).

Without Docker for the app itself (needs Redis and PostgreSQL reachable; defaults are `localhost`, override with `RELAY_REDIS_URL` and `RELAY_POSTGRES_DSN`):

```bash
uv sync
uv run python -m relay api --host 127.0.0.1 --port 8000
uv run python -m relay worker --handler noop --concurrency 8 --metrics-port 9100
uv run python -m relay reaper
uv run python -m relay scheduler
```

Worker handlers: `noop`, `delay:<ms>`, `effect` (inserts a row in an `effects` table inside the completion transaction; used to demonstrate and test effectively-once). Other settings: `RELAY_QUEUE`, `RELAY_CONSUMER`, `RELAY_VISIBILITY_MS` (reaper idle threshold, default 30000), `RELAY_METRICS_PORT`.

## Semantics

**Delivery is at-least-once; effects are effectively once.** Relay never claims exactly-once delivery. A job can be delivered more than once (a worker dies after running the handler but before acking). Two mechanisms keep the *effect* from repeating:

1. **Enqueue dedup.** With an `idempotency_key`, the API does `SET relay:idem:<key> <job-id> NX EX 86400`. A repeated request returns the original id with `duplicate: true` and enqueues nothing.
2. **Execution dedup.** The worker inserts a `completions` row keyed by job id in the same PostgreSQL transaction as the handler's effect. A redelivered job whose row exists is acked and skipped; if the handler fails, the transaction rolls back and the claim disappears.

This protects only effects written to PostgreSQL through that transaction (see `effect` handler). A handler that calls an external system can still fire twice.

**Retries and backoff.** A failed or timed-out (30 s default) handler is retried until `max_attempts`. The default policy is exponential backoff with full jitter (`uniform(0, min(60, 2^(attempt-1)))` seconds); a fixed-delay policy also exists. A retried job is held in a sorted set and promoted when due.

**Dead-letter queue.** When attempts are exhausted the job is marked `dead` and stored in PostgreSQL with its error. `GET /dlq` lists them; `POST /dlq/{id}/replay` enqueues a fresh copy (new id, attempts reset) and returns 409 if it was already replayed.

**Priorities.** One stream per queue and priority. Workers dequeue `high`, then `normal`, then `low`, FIFO within a priority. Each worker process also keeps a local heap of prefetched jobs ordered by priority and time. Priority is strict, so sustained high-priority load can starve `low`.

**Rate limits.** The API applies a token bucket per `queue` and `X-Client-Id` header (`anon` if absent), implemented as one Lua script in Redis. Defaults are 200 jobs/s with a burst of 400. A denied request gets `429` with `Retry-After`.

**Scheduling.** `delay_s` on `POST /jobs` holds the job until it is due; the scheduler process promotes due jobs. Cron schedules are registered on the scheduler process with a repeatable flag, `--cron NAME EXPR JOB_TYPE` (expression validated with croniter at startup; names must be unique). Each slot enqueues a fresh job on `RELAY_QUEUE` with payload `{"type": JOB_TYPE}`, and slots are claimed through the deduper so several schedulers do not double-fire. Handlers are chosen per worker (`--handler`), so `JOB_TYPE` is only a payload field your handler can read. Example: `uv run python -m relay scheduler --cron nightly "0 3 * * *" report --cron tick "* * * * *" ping`. The deduper claim and the enqueue are not atomic, so a crash between them can drop that slot.

## Failure modes

| Failure | What happens | Recovered by |
|---|---|---|
| Worker crash (SIGKILL) mid-job | The stream entry stays pending. After `RELAY_VISIBILITY_MS` of idle time it is claimed and put back on the ready stream; the job runs again. If the crashed run had finished its effect, the completion row makes the rerun a no-op. A job whose final attempt was lost goes to the dead-letter queue. | Reaper (`XAUTOCLAIM`), completion row |
| Redis restart | Compose runs Redis with `appendonly yes` and a volume, so streams, job hashes and consumer groups are replayed from the AOF. Writes from the last fsync window (about 1 s with the default `everysec`) can be lost; without AOF, queued and in-flight jobs would be lost. Workers, reaper, scheduler and API log the connection error, back off (0.5 s doubling to a 10 s cap) and reconnect by themselves; they do not exit. Calls that were in flight fail. A job whose acknowledgement failed stays leased until the reaper reclaims it after `RELAY_VISIBILITY_MS`; if its completion row was written the reaper marks it succeeded without running it again, even on its final attempt. A missing consumer group is recreated on the next dequeue. | AOF; loops retry with backoff; reaper; idempotency keys make API retries safe |
| PostgreSQL outage | Every process retries its startup schema check until PostgreSQL answers instead of exiting. While running, a failure of Relay's own database calls (the completion transaction, including a failed commit, or no connection before the handler starts) does not count as a failed attempt: the attempt is given back and the job is rescheduled with a delay (0.5 s doubling to a 10 s cap), so it cannot be dead-lettered by an outage. An error raised by your handler still counts as a failed attempt, including a connection error to some outside service. Relay's database calls made through `current_tx()` inside the handler count as Relay's own when their connection is lost; an effect that is rolled back is simply repeated. The API returns errors for `/dlq` and similar reads until the database is back. A job that fails its final attempt is written to `dead_letters` before it is marked `dead`; if that write fails the job stays leased and the reaper dead-letters it after `RELAY_VISIBILITY_MS`. | Retry with delay once PostgreSQL is back; reaper |
| Poison job (always fails) | Retried with backoff up to `max_attempts`, then dead-lettered with its error; other jobs are unaffected. | Worker, DLQ; operator replays after fixing |
| Clock skew | The reaper relies on Redis-measured idle time, not worker clocks. Delayed-job times and the latency histogram use the clock of the API/worker host, so skew shifts when delayed jobs fire and distorts latency by the skew. | Keep hosts on NTP |

Other limits: handlers are asyncio coroutines in one process, so CPU-bound handlers are limited by the GIL (scale with worker processes). Priorities are strict (starvation above).

## Observability

Workers serve Prometheus metrics on port 9100 (`--metrics-port`); the API serves `/metrics` itself. Prometheus scrapes both (`deploy/prometheus.yml`, workers discovered through DNS on the `worker` service).

| Metric | Type | Labels |
|---|---|---|
| `relay_jobs_enqueued_total` | counter | `queue` |
| `relay_jobs_finished_total` | counter | `queue`, `status` |
| `relay_job_retries_total` | counter | `queue` |
| `relay_dead_letters_total` | counter | `queue` |
| `relay_queue_depth` | gauge | `queue` |
| `relay_job_latency_seconds` | histogram (enqueue to complete, 5 ms to 30 s buckets) | `queue` |

The provisioned Grafana dashboard "Relay overview" (`deploy/grafana/dashboards/relay.json`) shows queue depth, throughput, success vs dead-letter rate, retry rate, p50/p95/p99 enqueue-to-complete latency, and workers up.

## Testing

```bash
uv sync
uv run ruff check . && uv run ruff format --check .
uv run mypy --strict
uv run pytest tests/unit                         # no services needed
bash tests/run-with-services.sh uv run pytest --cov --cov-report=term-missing
```

- **Unit** (`tests/unit`): in-memory broker and fakes, no I/O.
- **Integration** (`tests/integration`): real Redis and PostgreSQL started by `tests/run-with-services.sh` (a throwaway Compose project, removed on exit); without that script these tests skip. Includes the broker contract suite run against both brokers and end-to-end API tests (idempotency, priorities, DLQ replay, rate limit).
- **Chaos** (`tests/chaos`, marker `chaos`): kills worker processes mid-run and checks for lost jobs and duplicate effects. It is excluded from the default run (`-m 'not chaos'`); run it with:

```bash
bash tests/run-with-services.sh uv run pytest -m chaos tests/chaos
```

CI (`.github/workflows/ci.yaml`) runs the lint, format, strict type-check and coverage-gated test commands above on every push and pull request, with Redis and PostgreSQL as service containers; the chaos test runs in its own job.

## Benchmark

Locust scenario, commands and the Prometheus queries used to read throughput and latency are in [`bench/README.md`](bench/README.md); the full tables, methodology and hardware are in [`bench/RESULTS.md`](bench/RESULTS.md). One run per level on a 16-thread laptop CPU with the load generator, API, four workers, Redis and Postgres all on the same machine, so treat these as a single data point rather than a capacity claim.

| Metric | Value |
|---|---|
| Throughput | 1,360 completed jobs/s while 1,371 enqueues/s were achieved (1,500 offered); 0 failed requests; drained within 0.3 s |
| p95 enqueue → complete | 0.24 s at 1,500 offered enqueues/s (interpolated from histogram buckets) |
| Breaking point | not reached: no level exceeded 1 s p95 or produced errors; at 1,500 offered the load generator or API process became the limit, not the workers |
| Jobs lost when workers are killed mid-run | 0 of 2,000 (8 worker SIGKILLs and 1 reaper SIGKILL, one run) |
| Duplicate effects under chaos | 0 |
| Test coverage | 94% line coverage, 79 tests (Redis and Postgres required; chaos excluded) |
