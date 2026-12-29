# Relay: Durable Job Queue

[![CI](https://github.com/TanKaizokuO/Relay-Durable_Job_Queue/actions/workflows/ci.yaml/badge.svg)](https://github.com/TanKaizokuO/Relay-Durable_Job_Queue/actions/workflows/ci.yaml)

Relay is a background-job queue for work that must not be lost or applied twice. A client posts a job to an HTTP API; workers run it later. If a worker is killed halfway through, the job is picked up again and finished. If the same request is sent twice, or a job is delivered twice, its effect in PostgreSQL still happens once. Jobs that keep failing are set aside in a dead-letter queue where you can inspect and replay them.

Python 3.11 · asyncio · FastAPI · Redis Streams · PostgreSQL · Prometheus · Grafana · Locust · pytest

Relay is a portfolio-scale project, not a hosted product. The API has no authentication and the Docker Compose stack is meant for local use only (see [Limitations](#limitations)).

## Contents

[Demo](#demo) · [Quick start](#quick-start) · [Configuration](#configuration) · [Architecture](#architecture) · [Delivery semantics](#delivery-semantics) · [Failure modes](#failure-modes) · [Observability](#observability) · [Testing](#testing) · [Benchmark](#benchmark) · [Limitations](#limitations)

## Demo

This is a trimmed transcript from a real run of the Compose stack. A worker is killed with `SIGKILL` while it holds three jobs; the jobs are recovered and finish with `attempts: 2`; a poison job ends up in the dead-letter queue and is replayed. Lines marked `[...]` were cut. The full transcript is in [`docs/demo.md`](docs/demo.md).

```text
# 1. enqueue a job with an idempotency key, then repeat the request

$ curl -s -X POST localhost:8000/jobs -H 'content-type: application/json' -d '{"priority": "high", "payload": {"hello": "world"}, "idempotency_key": "demo-1"}'; echo
{"id":"16699e2f-61b2-4d5a-a819-9b2c7aedc4d4","duplicate":false}

$ curl -s -X POST localhost:8000/jobs -H 'content-type: application/json' -d '{"priority": "high", "payload": {"hello": "world"}, "idempotency_key": "demo-1"}'; echo
{"id":"16699e2f-61b2-4d5a-a819-9b2c7aedc4d4","duplicate":true}

$ curl -s localhost:8000/jobs/16699e2f-61b2-4d5a-a819-9b2c7aedc4d4; echo
{"id":"16699e2f-61b2-4d5a-a819-9b2c7aedc4d4","status":"succeeded","attempts":1,"error":null,"created_at":1797633178.2258503,"completed_at":1797633178.250338}

# 2. one worker (handler effect:20000) holds three jobs for 20 s each; SIGKILL it

# Three jobs enqueued: 8540a501-d3c9-4ccc-b3a1-f350f78acaec 8cd61cb6-c910-4038-9d71-de7113ddc3c6 6c565612-28df-4460-b71c-f4941c0fd357

$ curl -s localhost:8000/jobs/8540a501-d3c9-4ccc-b3a1-f350f78acaec; echo
{"id":"8540a501-d3c9-4ccc-b3a1-f350f78acaec","status":"running","attempts":1,"error":null,"created_at":1797633180.657501,"completed_at":null}

$ docker kill -s KILL relay-demo-slow-worker
relay-demo-slow-worker

[...]

# 3. a replacement worker starts; the reaper reclaims the lost jobs about 30 s after the kill

$ curl -s localhost:8000/jobs/8540a501-d3c9-4ccc-b3a1-f350f78acaec; echo
{"id":"8540a501-d3c9-4ccc-b3a1-f350f78acaec","status":"succeeded","attempts":2,"error":null,"created_at":1797633180.657501,"completed_at":1797633216.3171582}

$ curl -s localhost:8000/jobs/8cd61cb6-c910-4038-9d71-de7113ddc3c6; echo
{"id":"8cd61cb6-c910-4038-9d71-de7113ddc3c6","status":"succeeded","attempts":2,"error":null,"created_at":1797633180.6732466,"completed_at":1797633216.3178046}

$ curl -s localhost:8000/jobs/6c565612-28df-4460-b71c-f4941c0fd357; echo
{"id":"6c565612-28df-4460-b71c-f4941c0fd357","status":"succeeded","attempts":2,"error":null,"created_at":1797633180.6882281,"completed_at":1797633216.3180635}

$ docker compose -p relay-demo exec -T postgres psql -U relay -c 'SELECT count(*) AS effect_rows, count(DISTINCT job_id) AS distinct_jobs FROM effects'
 effect_rows | distinct_jobs 
-------------+---------------
           3 |             3
(1 row)

# 4. a poison job: dead after 3 attempts, listed in the dead-letter queue, replayed once

# Poison job enqueued: 361a33b5-f8bf-483d-aef4-4fe98cb3d8d1

$ curl -s localhost:8000/jobs/361a33b5-f8bf-483d-aef4-4fe98cb3d8d1; echo
{"id":"361a33b5-f8bf-483d-aef4-4fe98cb3d8d1","status":"dead","attempts":3,"error":"poison job","created_at":1797633230.7561882,"completed_at":1797633232.04719}

$ curl -s localhost:8000/dlq; echo
[{"id":"361a33b5-f8bf-483d-aef4-4fe98cb3d8d1","error":"poison job","failed_at":1797633232.043815,"replayed_at":null}]

$ curl -s -X POST localhost:8000/dlq/361a33b5-f8bf-483d-aef4-4fe98cb3d8d1/replay; echo
{"id":"c28f638c-3bf5-5448-b325-3d1d5b2a5931"}

$ curl -s -X POST localhost:8000/dlq/361a33b5-f8bf-483d-aef4-4fe98cb3d8d1/replay; echo
{"detail":"Dead letter already replayed"}
```

The Grafana dashboard "Relay overview" from the same run, showing real data from the demo and a few bursts of `noop` jobs sent afterwards (queue depth, throughput, success against dead-letter rate, retries, latency and workers up):

![Grafana dashboard "Relay overview" with data from the demo run](docs/grafana-dashboard.png)

## Quick start

Requires Docker. Running Relay without Docker also needs [uv](https://docs.astral.sh/uv/).

```bash
git clone https://github.com/TanKaizokuO/Relay-Durable_Job_Queue.git
cd Relay-Durable_Job_Queue
docker compose up --build
```

This starts the API (<http://localhost:8000>), 4 workers running the `noop` handler, the reaper, the scheduler, Redis (append-only file on), PostgreSQL, Prometheus (<http://localhost:9090>) and Grafana (<http://localhost:3000>, anonymous viewer, dashboard "Relay overview").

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

`POST /jobs` accepts `queue` (default `default`), `priority` (`high`, `normal` or `low`; default `normal`), `payload`, `idempotency_key`, `delay_s` and `max_attempts` (default 5). A job's status is `queued`, `scheduled`, `running`, `succeeded` or `dead`.

Stop the stack and delete its volumes with `docker compose down -v`.

### Without Docker for Relay itself

You need Redis and PostgreSQL reachable. The defaults point at `localhost`; set `RELAY_REDIS_URL` and `RELAY_POSTGRES_DSN` to change them.

```bash
uv sync
uv run python -m relay api --host 127.0.0.1 --port 8000
uv run python -m relay worker --handler noop --concurrency 8 --metrics-port 9100
uv run python -m relay reaper
uv run python -m relay scheduler
```

Run each command in its own terminal. The worker and the reaper both default to metrics port 9100, so on one host give one of them another port (for example `reaper --metrics-port 9101`).

### Handlers

A worker runs one handler for every job it takes (`--handler`). Relay ships these, for demonstration and testing:

| Handler | What it does |
|---|---|
| `noop` | Does nothing; the job succeeds. |
| `delay:<ms>` | Sleeps for `<ms>` milliseconds, then succeeds. |
| `delay:<min>-<max>` | Sleeps for a random time between `<min>` and `<max>` milliseconds, then succeeds. |
| `effect` | Inserts a row in an `effects` table inside the completion transaction. Used to show and test effectively-once execution. |
| `effect:<ms>` | Sleeps for `<ms>` milliseconds, then does what `effect` does. A job whose payload contains `"poison": true` fails instead. |

### Scheduling

`delay_s` on `POST /jobs` holds a job until it is due; the scheduler process promotes due jobs. Cron schedules are registered on the scheduler with a repeatable flag:

```bash
uv run python -m relay scheduler --cron nightly "0 3 * * *" report --cron tick "* * * * *" ping
```

Each slot enqueues a fresh job on `RELAY_QUEUE` with payload `{"type": JOB_TYPE}`. The expression is validated with croniter at startup and names must be unique. Slots are claimed through the same deduper as idempotency keys, so several schedulers do not double-fire. The claim and the enqueue are not atomic, so a crash between them can drop that slot.

## Configuration

Settings come from environment variables; a few have a command-line flag that overrides them. Invalid values (not a positive number, and so on) stop the process at startup with a message.

### Environment variables

| Variable | Default | Used by | Meaning |
|---|---|---|---|
| `RELAY_REDIS_URL` | `redis://localhost:6379/0` | all | Redis connection URL. |
| `RELAY_POSTGRES_DSN` | `postgresql://relay@localhost:5432/relay` | all | PostgreSQL connection string. |
| `RELAY_QUEUE` | `default` | worker, scheduler | Queue a worker reads, and the queue cron jobs are enqueued to. It does not limit the reaper. |
| `RELAY_CONSUMER` | host name | worker | Consumer name in the Redis consumer group; also recorded by the `effect` handler. |
| `RELAY_VISIBILITY_MS` | `30000` | reaper | How long a leased job may go without a heartbeat before the reaper reclaims it. |
| `RELAY_METRICS_PORT` | `9100` | worker, reaper | Port of the Prometheus metrics endpoint. |
| `RELAY_JOB_TIMEOUT_S` | `30` | worker | Seconds a job may run before it counts as failed. |
| `RELAY_RATE_LIMIT` | `200` | api | Token-bucket refill rate, jobs per second for each client and queue. |
| `RELAY_RATE_BURST` | `400` | api | Token-bucket capacity. |
| `RELAY_POOL_SIZE` | see [PostgreSQL connections](#postgresql-connections) | all | PostgreSQL connections held by each process. |

### Command-line flags

Run as `python -m relay <command>` (or `uv run python -m relay <command>`).

| Command | Flag | Default | Meaning |
|---|---|---|---|
| `api` | `--host` | `127.0.0.1` | Address to bind. The Compose file uses `0.0.0.0`. |
| `api` | `--port` | `8000` | Port to bind. |
| `api` | `--rate` | `RELAY_RATE_LIMIT` (200) | Tokens per second for each client and queue. |
| `api` | `--burst` | `RELAY_RATE_BURST` (400) | Token bucket capacity. |
| `worker` | `--queue` | `RELAY_QUEUE` (`default`) | Queue to read. |
| `worker` | `--handler` | `noop` | `noop`, `delay:<ms>`, `delay:<min>-<max>`, `effect` or `effect:<ms>`. |
| `worker` | `--concurrency` | `8` | Jobs run at once in this process. The Compose file uses 16. |
| `worker` | `--metrics-port` | `RELAY_METRICS_PORT` (9100) | Metrics port. |
| `worker` | `--pool-size` | `RELAY_POOL_SIZE`, else `--concurrency` + 2 | PostgreSQL connections. |
| `worker` | `--timeout` | `RELAY_JOB_TIMEOUT_S` (30) | Seconds a job may run before it fails. |
| `reaper` | `--queue` | every queue | Reclaim only this queue. Repeat the flag for several queues. |
| `reaper` | `--metrics-port` | `RELAY_METRICS_PORT` (9100) | Metrics port. |
| `scheduler` | `--cron NAME EXPR JOB_TYPE` | none | Enqueue a job with payload `{"type": JOB_TYPE}` on each `EXPR` slot. Repeatable. |

### PostgreSQL connections

A worker holds one connection for each running job, from before the handler starts until its completion is committed. Its pool therefore has to be as large as `--concurrency`; the default adds 2. A smaller pool caps how many jobs run at once. The other processes keep psycopg's default of 4.

PostgreSQL accepts at most `max_connections` connections (100 by default, a few of them reserved for superusers). Keep the sum over all processes below it: **workers x pool size**, plus the API, reaper and scheduler pools, plus anything else using the server. The Compose file's 4 workers at `--concurrency 16` take 4 x 18 = 72, and the other three processes 12. Before adding workers or raising concurrency, lower the other figure, raise `max_connections` or put a connection pooler in front. Each pool is opened at full size and kept there, so going over the limit shows up as connection errors in the logs.

### Database schema

Every process upgrades the schema when it starts. The migrations are the `MIGRATIONS` list in [`src/relay/store.py`](src/relay/store.py); applied versions are recorded in the `relay_migrations` table, and an advisory lock stops two processes from migrating at once. A database created by v0.1.0 is adopted as it is, without touching its rows. There are no downgrades. The demo `effects` table belongs to the `effect` handler and is not part of the migrations.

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
    reaper -.->|:9100 /metrics| prom
    prom --> grafana[Grafana]
```

Redis holds job state: one stream per queue and priority, a sorted set for held jobs, and one hash per job. PostgreSQL holds the completion rows and the dead-letter table.

The pieces:

- **API** accepts jobs, enforces the rate limit and idempotency keys, and serves job status, the dead-letter queue and metrics.
- **Worker** reads from the streams, runs the handler under a timeout and records the result. It heartbeats every job it holds, including jobs it has fetched but not yet started.
- **Reaper** finds jobs whose lease went stale (no heartbeat for `RELAY_VISIBILITY_MS`), because a worker died, and puts them back on the stream or dead-letters them when attempts are used up.
- **Scheduler** moves delayed and retried jobs back to the streams when they are due, and fires cron jobs.

Design choices:

- **Broker behind an interface.** Workers and the API use a `Broker` interface. The Redis Streams implementation is the real one; an in-memory implementation lets the unit tests run with no I/O. The same contract test suite runs against both.
- **Retry policy as a strategy.** Exponential backoff with full jitter is the default; a fixed delay also exists.
- **Atomic operations in Lua.** The token bucket and the stream state changes (settle, retry, heartbeat) are single Redis scripts, so a crash cannot leave them half done.
- **Priorities.** One stream per queue and priority. Workers read `high`, then `normal`, then `low`, in FIFO order within a priority. Each worker process also keeps a local heap of prefetched jobs ordered by priority and time. Priority is strict, so sustained high-priority load can starve `low`.

## Delivery semantics

**Delivery is at-least-once; effects are effectively once.** Relay does not claim exactly-once delivery. A job can be delivered more than once, for example when a worker dies after running the handler but before acknowledging it. Two mechanisms keep the effect from repeating:

1. **Enqueue dedup.** With an `idempotency_key`, the API does `SET relay:idem:<key> <job-id> NX EX 86400`. A repeated request returns the original id with `duplicate: true` and enqueues nothing. Keys last 24 hours.
2. **Execution dedup.** The worker inserts a `completions` row keyed by job id in the same PostgreSQL transaction as the handler's effect. A redelivered job whose row exists is acknowledged and skipped. If the handler fails, the transaction rolls back and the claim disappears.

This protects only effects written to PostgreSQL through that transaction (the `effect` handler does this). A handler that calls an external system can still fire twice.

**Retries and backoff.** A failed or timed-out handler is retried until `max_attempts`. The default policy is exponential backoff with full jitter: a delay drawn uniformly from 0 to `min(60, 2^(attempt-1))` seconds. A retried job waits in a sorted set until it is due.

**Dead-letter queue.** When attempts run out, the job is written to the `dead_letters` table with its error and then marked `dead`. `GET /dlq` lists them. `POST /dlq/{id}/replay` enqueues a fresh copy (new id, attempts reset) and returns 409 if that letter was already replayed. Replaying does not change the payload, so a job that fails because of its payload fails again until you fix the cause.

**Rate limits.** The API applies a token bucket per `queue` and `X-Client-Id` header (`anon` if absent), implemented as one Lua script in Redis. A denied request gets `429` with `Retry-After`.

## Failure modes

| Failure | What happens | Recovered by |
|---|---|---|
| Worker crash (SIGKILL) mid-job | The stream entry stays pending. After `RELAY_VISIBILITY_MS` without a heartbeat it is claimed and put back on the ready stream; the job runs again. If the crashed run had finished its effect, the completion row makes the rerun a no-op. A job whose final attempt was lost goes to the dead-letter queue. | Reaper (`XAUTOCLAIM`), completion row |
| Redis restart | Compose runs Redis with `appendonly yes` and a volume, so streams, job hashes and consumer groups are replayed from the append-only file. Writes from the last fsync window (about 1 s with the default `everysec`) can be lost; without it, queued and in-flight jobs would be lost. Workers, reaper, scheduler and API log the connection error, back off (0.5 s doubling to a 10 s cap) and reconnect by themselves; they do not exit. Calls that were in flight fail, so an `POST /jobs` during the restart can return 500. A job whose acknowledgement failed stays leased until the reaper reclaims it after `RELAY_VISIBILITY_MS`; if its completion row was written, the reaper marks it succeeded without running it again, even on its final attempt. A missing consumer group is recreated on the next dequeue. | Append-only file; loops retry with backoff; reaper; clients retry with an idempotency key |
| PostgreSQL outage | Every process retries its startup schema check until PostgreSQL answers instead of exiting. While running, a failure of Relay's own database calls (the completion transaction, including a failed commit, or no connection before the handler starts) does not count as a failed attempt: the attempt is given back and the job is rescheduled with a delay (0.5 s doubling to a 10 s cap), so an outage does not dead-letter it. An error raised by your handler still counts as a failed attempt, including a connection error to an outside service. Relay's own database calls made through `current_tx()` inside the handler count as Relay's when their connection is lost; an effect that is rolled back is simply repeated. The API returns errors for `/dlq` and similar reads until the database is back. A job that fails its final attempt is written to `dead_letters` before it is marked `dead`; if that write fails, the job stays leased and the reaper dead-letters it after `RELAY_VISIBILITY_MS`. | Retry with delay once PostgreSQL is back; reaper |
| Poison job (always fails) | Retried with backoff up to `max_attempts`, then dead-lettered with its error. Other jobs are unaffected. | Worker, DLQ; an operator replays after fixing the cause |
| Clock skew | The reaper relies on Redis-measured idle time, not worker clocks. Delayed-job times and the latency histogram use the clock of the API or worker host, so skew shifts when delayed jobs fire and distorts latency by the skew. | Keep hosts on NTP |

Handlers are asyncio coroutines in one process, so CPU-bound handlers are limited by the GIL; scale with more worker processes.

## Observability

Workers and the reaper serve Prometheus metrics on port 9100 (`--metrics-port`); the API serves `/metrics` itself. Prometheus scrapes all three (`deploy/prometheus.yml`; workers are discovered through DNS on the `worker` service).

| Metric | Type | Labels |
|---|---|---|
| `relay_jobs_enqueued_total` | counter | `queue` |
| `relay_jobs_finished_total` | counter | `queue`, `status` |
| `relay_job_retries_total` | counter | `queue` |
| `relay_dead_letters_total` | counter | `queue` |
| `relay_queue_depth` | gauge | `queue` |
| `relay_job_latency_seconds` | histogram (enqueue to complete, 5 ms to 30 s buckets) | `queue` |

The provisioned Grafana dashboard "Relay overview" (`deploy/grafana/dashboards/relay.json`) shows queue depth, throughput, success against dead-letter rate, retry rate, p50/p95/p99 enqueue-to-complete latency, and workers up.

## Testing

```bash
uv sync
uv run ruff check . && uv run ruff format --check .
uv run mypy --strict
uv run pytest tests/unit                         # no services needed
bash tests/run-with-services.sh uv run pytest --cov --cov-report=term-missing
```

- **Unit** (`tests/unit`): in-memory broker and fakes, no I/O.
- **Integration** (`tests/integration`): real Redis and PostgreSQL started by `tests/run-with-services.sh` (a throwaway Compose project, removed on exit); without that script these tests skip. They include the broker contract suite run against both brokers, end-to-end API tests (idempotency, priorities, DLQ replay, rate limit) and smoke tests that start each CLI command.
- **Chaos** (`tests/chaos`, marker `chaos`): runs real worker and reaper processes, kills them mid-job with SIGKILL, adds poison jobs, and checks for lost jobs and duplicate effects. It is excluded from the default run; run it with:

```bash
bash tests/run-with-services.sh uv run pytest -m chaos tests/chaos
```

CI (`.github/workflows/ci.yaml`) runs lint, format, strict type-check and the coverage-gated tests (85% minimum) on every push and pull request, with Redis and PostgreSQL as service containers. The chaos tests run in their own job, and a build job builds the wheel (`uv build`) and the Docker image.

## Benchmark

The Locust scenario, commands and the Prometheus queries used to read throughput and latency are in [`bench/README.md`](bench/README.md); the full tables, methodology and hardware are in [`bench/RESULTS.md`](bench/RESULTS.md). Measured on a 16-thread laptop CPU, with the load generator, API, four workers, Redis and PostgreSQL all on the same machine. The benchmark ran the services as host processes, not under Docker Compose. Treat the numbers as one machine's data, not a capacity claim.

**Slow jobs, before and after the pool fix.** Four workers at `--concurrency 16`, jobs of 50 to 200 ms, 250 jobs/s offered, two runs each:

| PostgreSQL connections per worker | Completed jobs/s | p95 enqueue to complete |
|---|---:|---:|
| 4 (the limit up to v0.1.0) | 118 to 119 | 28.2 s |
| 18 (the new default) | 246 | 0.49 s |

The new default kept up with the load, so 246 is not its maximum.

**Jobs that do nothing (`noop`).** One run per level, made before v0.1.0 with 4 connections per worker, and not repeated since:

| Metric | Value |
|---|---|
| Throughput | 1,360 completed jobs/s while 1,371 enqueues/s were achieved (1,500 offered); 0 failed requests; drained within 0.3 s |
| p95 enqueue to complete | 0.24 s at 1,500 offered enqueues/s (interpolated from histogram buckets) |
| Breaking point | Not reached: no level exceeded 1 s p95 or produced errors; at 1,500 offered the load generator or API process became the limit, not the workers |
| Jobs lost when workers are killed mid-run | 0 of 2,000 (8 worker SIGKILLs and 1 reaper SIGKILL; repeated in CI on every push) |
| Duplicate effects under chaos | 0 |
| Test coverage | 94% line coverage, 79 tests at the time of the benchmark (Redis and PostgreSQL required; chaos excluded) |

## Limitations

- **No authentication.** Anyone who can reach the API can enqueue jobs, read job status, and list and replay dead letters. The Compose file uses PostgreSQL trust authentication (no password) and anonymous Grafana access, so the stack is for local use only.
- **Finished job records in Redis never expire.** Each job keeps a hash in Redis after it succeeds or dies, so Redis memory grows with the number of jobs. Completion rows in PostgreSQL are also kept. Idempotency keys do expire (24 hours).
- **Enqueue during a Redis restart can return 500.** Clients should retry with an `idempotency_key`; a retry then returns the original job instead of creating a second one.
- **A job can be dead-lettered without a real final failure.** If Redis and PostgreSQL are both down during a job's final attempt, the reaper can still dead-letter it afterwards as "worker lost while processing final attempt". Replay it from `/dlq`.
- **Cron jobs go only to `RELAY_QUEUE`** (the scheduler's queue), and a crash between the slot claim and the enqueue can drop that slot.
- **Queue depth is reported only for queues a worker or the API touches.** A queue nobody enqueues to or reads from through those processes has no `relay_queue_depth` series.
- **Effects outside PostgreSQL can repeat.** The completion transaction covers only writes made through `current_tx()`. A handler that calls an external service can run its effect twice.
- **Priorities are strict**, so sustained high-priority load can starve `low`.
- **Handlers are Python coroutines in the worker process**, so CPU-bound work is limited by the GIL.
- **Benchmark numbers come from one machine**, with host processes rather than Compose. The `noop` table is one run per level and predates v0.1.0 (see [Benchmark](#benchmark)).

## License

[MIT](LICENSE).
