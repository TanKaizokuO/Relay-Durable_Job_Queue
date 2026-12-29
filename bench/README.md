# Benchmark

[`locustfile.py`](locustfile.py) drives `POST /jobs` on the API. The workers in `compose.yaml` run the `noop` handler, so the numbers measure Relay itself (API, Redis, Postgres completion rows), not handler work. Record results in [`RESULTS.md`](RESULTS.md).

## Run

```bash
# 1. Start everything (API :8000, 4 workers, Redis, Postgres, Prometheus :9090, Grafana :3000).
docker compose up --build --detach --wait redis postgres api worker reaper scheduler prometheus grafana

# Optional: change the worker count.
docker compose up --detach --scale worker=2 worker

# 2. Install Locust (dependency group `bench`) and run headless.
uv sync --group bench
uv run --group bench locust -f bench/locustfile.py --headless \
  --host http://localhost:8000 \
  --users 50 --spawn-rate 10 --run-time 2m \
  --csv bench/out/run --html bench/out/run.html

# 3. Stop.
docker compose down --volumes
```

Tunables (environment variables read by the locustfile):

| Variable | Default | Meaning |
|---|---|---|
| `RELAY_BENCH_RATE` | `5` | Enqueues per second per simulated user. Offered load is about `users × RATE`. |
| `RELAY_BENCH_HIGH` / `_NORMAL` / `_LOW` | `1` / `3` / `6` | Priority mix weights. |
| `RELAY_BENCH_QUEUE` | `default` | Queue to enqueue into. Workers consume `default` unless started with `--queue`. |

Each simulated user sends its own `X-Client-Id`, so the API's per-client token bucket (`rate=200`, `burst=400` per queue and client) is not the limit unless one user's rate exceeds 200/s. A `429` shows up in Locust as a failure.

To find the breaking point, raise `--users` (or `RELAY_BENCH_RATE`) in steps and repeat until p95 enqueue-to-complete exceeds 1 s or the error rate rises, then record what saturated (see below).

## Reading throughput and latency

Open Grafana at <http://localhost:3000> (dashboard "Relay overview") or query Prometheus at <http://localhost:9090>. Workers expose metrics on port 9100 and Prometheus discovers every replica through DNS; the API exposes `/metrics` itself.

| What | PromQL |
|---|---|
| Completed jobs/s (all workers) | `sum(rate(relay_jobs_finished_total{status="succeeded"}[1m]))` |
| Enqueued jobs/s (API) | `sum(rate(relay_jobs_enqueued_total[1m]))` |
| p50 / p95 / p99 enqueue → complete | `histogram_quantile(0.95, sum by (le) (rate(relay_job_latency_seconds_bucket[1m])))` (use 0.50, 0.95, 0.99) |
| Queue depth | `max by (queue) (relay_queue_depth)` |
| Retry rate | `sum(rate(relay_job_retries_total[1m]))` |
| Dead letters/s | `sum(rate(relay_dead_letters_total[1m]))` |

From the shell:

```bash
curl -s http://localhost:9090/api/v1/query \
  --data-urlencode 'query=histogram_quantile(0.95, sum by (le) (rate(relay_job_latency_seconds_bucket[1m])))'
```

Enqueue throughput and API-side latency come from Locust's own CSV (`bench/out/run_stats.csv`). Worker throughput is the completed-jobs rate above; when queue depth grows during a run, workers (or Redis/Postgres) are the bottleneck, and when depth stays near zero the API or the load generator is.

`relay_job_latency_seconds` buckets stop at 30 s, so quantiles above that are clipped to the top bucket.

To find what saturated, watch `docker stats` for the `redis`, `postgres`, `api` and `worker` containers while ramping.

## Run without building images

When container builds are unavailable, [`run_local.py`](run_local.py) runs the API and workers as host processes while Redis and Postgres run in Docker through the test helper, then drives Locust, drains the queue and prints a JSON summary (offered and achieved enqueue rate, API latency, completions during load, drain time, enqueue → complete quantiles, CPU and commit):

```bash
tests/run-with-services.sh uv run --group bench python bench/run_local.py \
  --workers 4 --concurrency 16 --users 50 --rate 5 --duration 30
```

### Slow-handler mode

`noop` returns at once, so it cannot show how many jobs a worker runs at the same time. With `--handler delay:50-200` every job awaits a random 50 to 200 ms while it holds its PostgreSQL connection, as a handler waiting on I/O would. `--pool-size` sets the connections per worker: `4` is what v0.1.0 used, and leaving it out gives the current `--concurrency + 2`. Run both on an otherwise idle machine:

```bash
# before: the v0.1.0 pool of 4 connections per worker
tests/run-with-services.sh uv run --group bench python bench/run_local.py \
  --workers 4 --concurrency 16 --users 50 --rate 5 --duration 25 \
  --handler delay:50-200 --pool-size 4 --out bench/out/slow-pool4

# after: pool sized from --concurrency
tests/run-with-services.sh uv run --group bench python bench/run_local.py \
  --workers 4 --concurrency 16 --users 50 --rate 5 --duration 25 \
  --handler delay:50-200 --out bench/out/slow-auto
```

The offered load is meant to be more than 4 connections per worker can finish and less than 16 can. Each run takes about a minute or less, including the drain.

Everything shares one machine, so the load generator competes with the system under test for CPU. `RESULTS.md` records the levels that were run this way.
