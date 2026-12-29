# Benchmark results

**Status: measured on one machine, with host processes; the `noop` table once per level, the slow-handler comparison twice per setting** (see [Methodology](#methodology)). The Docker Compose procedure in [`README.md`](README.md) has not been run, so there are no Prometheus/Grafana-derived numbers yet. Treat everything below as a single-machine data point, not a deployment capacity claim.

## Methodology

- **Command:** `tests/run-with-services.sh uv run --group bench python bench/run_local.py --workers 4 --concurrency 16 --users U --rate 5 --duration 30`, one run per load level.
- **System under test:** one API process (uvicorn, single worker), four `relay worker` processes (`noop` handler, `--concurrency 16`) as host processes; Redis (AOF on) and Postgres in Docker containers started by `tests/run-with-services.sh`. The Locust load generator ran on the same machine and competes for the same CPU.
- **Load:** Locust, headless, `bench/locustfile.py`, `POST /jobs` with a 1:3:6 high/normal/low priority mix, `U` users at 5 enqueues/s each, 30 s of load after a ramp of at most 50 users/s.
- **Enqueue columns:** Locust's own aggregate request statistics (`bench/out/*_stats.csv`).
- **Completion columns:** `relay_jobs_finished_total` summed over the four workers' `/metrics` endpoints, read when Locust stops (during-load rate) and again once the workers have drained the queue (drain time). "Enqueue → complete" quantiles are interpolated from the summed `relay_job_latency_seconds` buckets (broker clock), so they are only as fine as the bucket boundaries.
- **Not measured:** repeats (each level was run once), run-to-run variance, anything under Docker Compose, multi-host deployments.

## Hardware and environment

| Item | Value |
|---|---|
| CPU model and core count | Intel Core Ultra 9 285H, 16 logical cores |
| RAM | 30 GiB |
| Storage | NVMe, ext4 |
| OS and kernel | Linux 7.0.0-44-generic |
| Docker / Compose version | Docker 29.10.1 / Compose 5.8.1 (Redis and Postgres only) |
| Python | 3.11.15 |
| Relay commit | `e5c78f2` |
| Worker processes / concurrency | 4 / 16 |
| Run duration and repeats | 30 s of load per level, 1 run per level |

## Results

| Offered enqueues/s | Achieved enqueues/s | Failed requests | API p50 / p95 / p99 (ms) | Completed jobs/s during load | Drain time after load | Enqueue → complete p50 / p95 / p99 (s) |
|---:|---:|---:|---|---:|---:|---|
| 250 | 250.9 | 0 | 38 / 74 / 100 | 248.4 | 0.0 s | 0.061 / 0.200 / 0.240 |
| 500 | 493.2 | 0 | 64 / 100 / 130 | 488.8 | 0.0 s | 0.077 / 0.219 / 0.244 |
| 1,000 | 951.5 | 0 | 60 / 120 / 160 | 943.7 | 0.0 s | 0.088 / 0.232 / 0.248 |
| 1,500 | 1,370.6 | 0 | 66 / 140 / 210 | 1,360.0 | 0.3 s | 0.093 / 0.240 / 0.385 |

What the table supports:

- Every enqueued job was finished once the queue drained (finished total equals the API's enqueued total at each level).
- Up to 1,000 offered enqueues/s the stack kept up; at 1,500 offered, the achieved rate was 1,370.6/s, so something upstream of the workers (the single API process or the Locust process, both CPU-bound on the same host) became the limit. That component was not isolated, and no level reached p95 enqueue → complete above 1 s or any request error, so **the breaking point was not reached**.
- The worker side was not the limiting factor in these runs: drain time after load was at most 0.3 s.

**These runs had only 4 PostgreSQL connections per worker, not 16.** Up to v0.1.0 the pool was stuck at psycopg's default, so each worker ran at most 4 jobs at once whatever `--concurrency` said. The `noop` handler returns at once, which hid it. The next section measures the effect.

## Slow handler: before and after the pool fix

Each job awaits a random 50 to 200 ms. Command, with and without `--pool-size 4`:

`tests/run-with-services.sh uv run --group bench python bench/run_local.py --workers 4 --concurrency 16 --users 50 --rate 5 --duration 25 --handler delay:50-200`

| Connections per worker | Run | Offered jobs/s | Completed jobs/s during load | Drain time after load | Enqueue → complete p50 / p95 / p99 (s) | Failed requests |
|---|---:|---:|---:|---:|---|---:|
| 4 (the old limit) | 1 | 250 | 118.3 | 26.2 s | 12.10 / 28.21 / 29.64 | 0 |
| 4 (the old limit) | 2 | 250 | 118.9 | 27.5 s | 12.34 / 28.23 / 29.65 | 0 |
| 18 (`--concurrency` + 2) | 1 | 250 | 246.0 | 0.3 s | 0.216 / 0.491 / 0.866 | 0 |
| 18 (`--concurrency` + 2) | 2 | 250 | 246.4 | 0.3 s | 0.211 / 0.490 / 0.868 | 0 |

- With 4 connections the workers could not keep up. Four workers running 4 jobs of 125 ms on average can finish at most 128 jobs/s, close to the 118 measured.
- With 18 the workers kept up with the load, so 246 jobs/s is what was offered, **not a maximum**.
- Both settings ran the same code (commit `2051784`, 29 December 2026), so the pool size is the only difference. "Before" is not a run of the v0.1.0 release itself.
- Same laptop as above. The API, workers and load generator were together held to 4 of its 16 logical cores; Redis and PostgreSQL were not. Do not compare these rows with the `noop` table.

## Chaos test

Measured by `tests/run-with-services.sh uv run pytest -m chaos -s` (real worker and reaper subprocesses killed with SIGKILL while jobs are in flight; counts read from Postgres):

| Run | Jobs | Worker kills | Reaper kills | Redeliveries | Jobs lost | Duplicate effects | Elapsed |
|---|---:|---:|---:|---:|---:|---:|---:|
| `test_chaos` (seed 20261006) | 2,000 | 8 | 1 | 145 | 0 | 0 | 11.9 s |
| quick variant (seed 20261006) | 200 | 2 | 0 | 20 | 0 | 0 | 5.5 s |

One run of each, before v0.1.0. CI repeats both on every push; for example, [the run of 26 December 2026](https://github.com/TanKaizokuO/Relay-Durable_Job_Queue/actions/runs/52004050262) also lost 0 of 2,000 jobs. "Redeliveries" is the test's own count of deliveries still owned by a killed consumer at the moment of the kill.

## Test coverage

| Metric | Value |
|---|---|
| Line coverage (`pytest --cov=relay` with Redis and Postgres, chaos excluded) | 94% (1,029 statements, 62 missed), 79 tests |
