# Relay: plan

**One line:** a background-job service that never loses work. Jobs survive worker crashes, retries don't cause duplicates, and every stage is measured.

**Budget:** ~35 h · **Window:** 2 Oct → 16 Oct 2026 (about 2.5 h a day)
**Why the deadline is firm:** the Microsoft SWE Intern resume (job 200041085) already claims Relay as `TO BUILD`. If it slips past mid-Oct, the fallback is `linkdin_connector` (see the handoff).
**Titles:** Backend, Full Stack, AI · **Spec:** `~/Code/Job_report/resume/projects_to_build.md` §1

---

## Stack

Python 3.11, asyncio, FastAPI, Redis Streams, PostgreSQL, Docker Compose, Prometheus + Grafana, Locust, pytest, GitHub Actions. Tooling: `uv`, `ruff`, `mypy --strict`.

## Architecture (first draft, to become the README diagram)

```
client ──POST /jobs──▶ FastAPI API ──▶ RateLimiter (token bucket, Redis Lua)
                                   ──▶ Idempotency check (SET NX EX)
                                   ──▶ Broker.enqueue ──▶ Redis Stream per priority
                                                            │  (consumer group)
Scheduler (sorted set, delayed + cron) ─────────────────────┘
                                                            ▼
                                   Worker pool ◀── XREADGROUP (high → low priority)
                                     │  success → XACK + completion row in Postgres
                                     │  failure → RetryPolicy → re-enqueue with delay
                                     │  retries exhausted → dead_letter table (Postgres)
Reaper ── XAUTOCLAIM on entries idle > visibility timeout ──▶ redelivers jobs from dead workers
/metrics ──▶ Prometheus ──▶ Grafana dashboard (provisioned in Compose)
```

## Core design (the OOP interview story)

| Class | Job |
|---|---|
| `Job` | id, queue, payload, priority, idempotency key, attempts, timestamps (Pydantic model) |
| `Broker` | enqueue / dequeue / ack / nack over Redis Streams; hidden behind an interface so tests can use an in-memory fake |
| `Worker` | pulls, runs the handler under a timeout, reports the result; sends a heartbeat |
| `RetryPolicy` (interface) | `ExponentialBackoff` (with full jitter) and `FixedDelay`, chosen per queue (strategy pattern) |
| `Scheduler` | delayed jobs and cron jobs from a Redis sorted set |
| `Reaper` | reclaims jobs whose worker died (visibility timeout) |
| `RateLimiter` | token bucket per queue and per client, one atomic Lua script |
| `DeadLetterStore` | Postgres table plus a replay endpoint |

**Be precise about "no duplicates":** delivery is at-least-once. Two separate mechanisms make the *effect* happen once:
1. **Enqueue dedup:** `SET idem:{key} NX EX` stops a retried client request from creating a second job.
2. **Execution dedup:** before running, the worker checks a `completions` row keyed by job id, and writes that row in the same transaction as the handler's side effect. A redelivered job that already finished is acked and skipped.

Say "effectively once", never "exactly once", in the README and in interviews.

---

## Milestones

| # | Dates | Hours | Deliverable | Done when |
|---|---|---|---|---|
| M0 | 2 Oct | 4 | Skeleton: `pyproject`, `src/relay/`, Compose (redis, postgres), CI (ruff, mypy, pytest), README stub | `docker compose up` works and CI is green on the first PR |
| M1 | 3–5 Oct | 8 | `Job`, `Broker`, `Worker`, `RetryPolicy` written test-first (`/tdd`); API `POST /jobs`, `GET /jobs/{id}` | A job round-trips; a failing job retries with backoff; unit and integration tests pass |
| M2 | 6–8 Oct | 7 | Reaper (visibility timeout), both idempotency layers, DLQ in Postgres plus `POST /dlq/{id}/replay` | **Chaos test**: kill N of M workers mid-run → 0 lost, 0 double effects, run in CI |
| M3 | 9–10 Oct | 6 | Token-bucket limiter (Lua), priority streams (with a heap in the local dispatcher), `Scheduler` for delayed and cron jobs | Limiter unit tests, including a burst test; a delayed job fires within ±1 s |
| M4 | 11–13 Oct | 6 | `/metrics` (depth, throughput, retry rate, p50/p95/p99), a provisioned Grafana dashboard, a Locust scenario | Numbers recorded in `bench/RESULTS.md`, including the breaking point and its cause |
| M5 | 14–16 Oct | 4 | README (diagram, results table, failure modes, trade-offs), a 90-s GIF of the chaos test with Grafana, badge, pin | The Definition of Done below is all ticked |

**If behind by 13 Oct:** cut cron (keep delayed jobs) and the priority heap. Keep the reaper, idempotency, DLQ, chaos test and metrics, because those are the resume bullet.

## What to measure (resume numbers)

| Metric | How | Target / note |
|---|---|---|
| Throughput (jobs/s) | Locust + no-op handler, 4 workers, on a laptop | record the actual value; state the hardware |
| p95 enqueue→complete latency | Prometheus histogram | record it |
| Breaking point | ramp Locust until p95 > 1 s or errors | record the cause (Redis CPU? Postgres? GIL?) |
| Lost jobs under chaos | `tests/chaos/` kills workers with SIGKILL | **0 of K** |
| Duplicate effects under chaos | count completion rows vs unique job ids | **0** |
| Test coverage | `pytest --cov` | ≥ 85% |

**Bullet:** "Built a fault-tolerant job queue in Python that processed **N jobs/s at M ms p95**, losing **0 of K jobs** when workers were killed mid-run, using visibility timeouts, idempotency keys and a dead-letter queue."

## Failure modes to write up honestly

- Redis restarts without AOF lose in-flight stream entries → note `appendonly yes` and what it costs.
- A handler with external side effects that aren't transactional can still double-fire. The completion row only protects effects written to Postgres.
- Clock skew between workers affects the visibility timeout; the reaper relies on Redis idle time, not wall clocks.
- The Python GIL limits CPU-bound handlers; scale with processes, not threads.

## Interview topics this prepares

At-least-once vs exactly-once, idempotency, backoff with jitter, percentiles, horizontal scaling, the strategy pattern, token bucket vs leaky bucket vs sliding window.

## Definition of Done

- [x] One-line problem statement and architecture diagram in the README
- [x] `docker compose up` works from a clean clone (API, workers, Redis, Postgres, Prometheus, Grafana)
- [ ] 90-s GIF (chaos test + Grafana), or a public read-only Grafana snapshot
- [x] Results table with 3+ measured numbers
- [x] Failure modes / trade-offs section
- [x] GitHub Actions CI (lint, types, tests, chaos test) with a badge
- [ ] Small labelled commits merged through PRs
- [ ] Pushed to `TanKaizokuO/Relay-Durable_Job_Queue` with `/push-to-gh`, and pinned
- [ ] Tracking: add Locust and Prometheus to `~/Code/Tanishq_current_ability.md`; flip Relay to `BUILT` in `resume/Microsoft_SWE-Intern/things_mentioned.md` and fill in the real numbers

## First session (2 Oct)

1. `uv init`, then add the `src/relay/` layout, ruff, mypy and pytest.
2. `compose.yaml` with redis:7 and postgres:16.
3. CI workflow. Open the first PR and merge it.
4. Use `/codebase-design` for the `Broker` / `RetryPolicy` interfaces, then `/tdd` on `ExponentialBackoff`.
