"""Local benchmark: API, workers and Locust run as host processes.

Redis and Postgres come from Docker through tests/run-with-services.sh, so no image build
is needed. Everything shares one machine, so the numbers describe that machine, not a
deployment. Run:

    tests/run-with-services.sh uv run --group bench python bench/run_local.py \
        --workers 4 --concurrency 16 --users 50 --rate 5 --duration 45

The default ``noop`` handler measures Relay's own overhead. For the slow-handler mode, where
each job awaits a random 50 to 200 ms, add ``--handler delay:50-200``; ``--pool-size``
sets each worker's PostgreSQL connections (v0.1.0 had a fixed 4).

Prints one JSON object with the load that was offered, what completed, and latency
quantiles taken from the workers' ``relay_job_latency_seconds`` histograms.
"""

import argparse
import csv
import json
import os
import platform
import subprocess
import sys
import time
import urllib.request
from collections import defaultdict
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

from prometheus_client.parser import text_string_to_metric_families

ROOT = Path(__file__).resolve().parent.parent
API_PORT = 8000
WORKER_METRICS_BASE = 9101


def scrape(port: int) -> list[tuple[str, dict[str, str], float]]:
    with urllib.request.urlopen(f"http://127.0.0.1:{port}/metrics", timeout=5) as response:
        text = response.read().decode()
    return [
        (sample.name, dict(sample.labels), sample.value)
        for family in text_string_to_metric_families(text)
        for sample in family.samples
    ]


def total(ports: list[int], name: str) -> float:
    return sum(value for port in ports for n, _, value in scrape(port) if n == name)


def quantile(ports: list[int], q: float) -> float:
    """Prometheus-style histogram_quantile over the summed worker buckets."""
    buckets: dict[float, float] = defaultdict(float)
    for port in ports:
        for name, labels, value in scrape(port):
            if name == "relay_job_latency_seconds_bucket":
                buckets[float(labels["le"])] += value
    bounds = sorted(buckets)
    count = buckets[bounds[-1]] if bounds else 0.0
    if count == 0:
        return float("nan")
    rank = q * count
    previous_bound, previous_count = 0.0, 0.0
    for bound in bounds:
        if buckets[bound] >= rank:
            if bound == float("inf"):
                return previous_bound
            span = buckets[bound] - previous_count
            fraction = (rank - previous_count) / span if span else 0.0
            return previous_bound + (bound - previous_bound) * fraction
        previous_bound, previous_count = bound, buckets[bound]
    return previous_bound


def wait_for_api() -> None:
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{API_PORT}/healthz", timeout=1):
                return
        except OSError:
            time.sleep(0.2)
    raise RuntimeError("API did not become healthy within 30 s")


@contextmanager
def started(*command: str) -> Iterator[subprocess.Popen[bytes]]:
    process = subprocess.Popen(command, cwd=ROOT, stdout=subprocess.DEVNULL)
    try:
        yield process
    finally:
        process.terminate()
        try:
            process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            process.kill()


def run_locust(users: int, rate: float, duration: int, csv_prefix: Path) -> dict[str, str]:
    csv_prefix.parent.mkdir(parents=True, exist_ok=True)
    env = {**os.environ, "RELAY_BENCH_RATE": str(rate)}
    subprocess.run(
        [
            sys.executable, "-m", "locust", "-f", "bench/locustfile.py", "--headless",
            "--host", f"http://127.0.0.1:{API_PORT}", "--users", str(users),
            "--spawn-rate", str(min(users, 50)), "--run-time", f"{duration}s",
            "--csv", str(csv_prefix), "--only-summary",
        ],
        cwd=ROOT,
        env=env,
        check=True,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )  # fmt: skip
    with (csv_prefix.parent / f"{csv_prefix.name}_stats.csv").open() as handle:
        return next(row for row in csv.DictReader(handle) if row["Name"] == "Aggregated")


def environment() -> dict[str, str]:
    cpu = next(
        (line.split(":", 1)[1].strip() for line in Path("/proc/cpuinfo").read_text().splitlines()
         if line.startswith("model name")),
        platform.processor(),
    )  # fmt: skip
    commit = subprocess.run(
        ["git", "rev-parse", "--short", "HEAD"], cwd=ROOT, capture_output=True, text=True
    ).stdout.strip()
    return {
        "cpu": cpu,
        "logical_cores": str(os.cpu_count()),
        "kernel": platform.release(),
        "python": platform.python_version(),
        "relay_commit": commit,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0] if __doc__ else None)
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--concurrency", type=int, default=16)
    parser.add_argument("--handler", default="noop", help="worker handler, e.g. delay:50-200")
    parser.add_argument(
        "--pool-size", type=int, default=None, help="connections per worker (default: automatic)"
    )
    parser.add_argument("--users", type=int, default=50)
    parser.add_argument("--rate", type=float, default=5.0, help="enqueues/s per user")
    parser.add_argument("--duration", type=int, default=45, help="load seconds")
    parser.add_argument("--out", type=Path, default=ROOT / "bench" / "out" / "run")
    args = parser.parse_args()

    worker_ports = [WORKER_METRICS_BASE + i for i in range(args.workers)]
    pool_option = [] if args.pool_size is None else ["--pool-size", str(args.pool_size)]
    with started(sys.executable, "-m", "relay", "api", "--port", str(API_PORT)):
        wait_for_api()
        workers = [
            started(
                sys.executable,
                "-m",
                "relay",
                "worker",
                "--concurrency",
                str(args.concurrency),
                "--metrics-port",
                str(port),
                "--handler",
                args.handler,
                *pool_option,
            )  # fmt: skip
            for port in worker_ports
        ]
        for worker in workers:
            worker.__enter__()
        try:
            time.sleep(2)  # let every worker join the consumer group and bind metrics
            started_at = time.monotonic()
            stats = run_locust(args.users, args.rate, args.duration, args.out)
            load_seconds = time.monotonic() - started_at
            enqueued = total([API_PORT], "relay_jobs_enqueued_total")
            done_during_load = total(worker_ports, "relay_jobs_finished_total")
            drain_started = time.monotonic()
            while total(worker_ports, "relay_jobs_finished_total") < enqueued:
                if time.monotonic() - drain_started > 120:
                    break
                time.sleep(0.25)
            drain_seconds = time.monotonic() - drain_started
            finished = total(worker_ports, "relay_jobs_finished_total")
            report = {
                "environment": environment(),
                "config": {
                    "workers": args.workers, "concurrency": args.concurrency,
                    "handler": args.handler, "pool_size": args.pool_size or "automatic",
                    "users": args.users, "rate_per_user": args.rate,
                    "load_seconds": round(load_seconds, 1),
                },
                "enqueue": {
                    "offered_per_s": args.users * args.rate,
                    "requests": int(stats["Request Count"]),
                    "failures": int(stats["Failure Count"]),
                    "achieved_per_s": round(float(stats["Requests/s"]), 1),
                    "api_p50_ms": float(stats["50%"]),
                    "api_p95_ms": float(stats["95%"]),
                    "api_p99_ms": float(stats["99%"]),
                },
                "complete": {
                    "enqueued_total": int(enqueued),
                    "finished_total": int(finished),
                    "finished_during_load_per_s": round(done_during_load / load_seconds, 1),
                    "drain_seconds_after_load": round(drain_seconds, 1),
                    "e2e_p50_s": round(quantile(worker_ports, 0.50), 3),
                    "e2e_p95_s": round(quantile(worker_ports, 0.95), 3),
                    "e2e_p99_s": round(quantile(worker_ports, 0.99), 3),
                },
            }  # fmt: skip
            print(json.dumps(report, indent=2))
        finally:
            for worker in reversed(workers):
                worker.__exit__(None, None, None)


if __name__ == "__main__":
    main()
