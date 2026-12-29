import argparse
import asyncio
import math
import signal
import sys
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator, Sequence
from contextlib import asynccontextmanager, contextmanager
from dataclasses import dataclass
from typing import Any, cast

import uvicorn
from croniter import croniter
from prometheus_client import CollectorRegistry, start_http_server
from psycopg_pool import AsyncConnectionPool
from redis.asyncio import Redis

from relay.api import create_app
from relay.config import Settings
from relay.dispatcher import PriorityDispatcher
from relay.handlers import ensure_effects_table, get_handler
from relay.idempotency import EnqueueDeduper
from relay.jobs import Job
from relay.metrics import Metrics
from relay.ratelimit import TokenBucketLimiter
from relay.reaper import Reaper
from relay.redis_broker import RedisStreamsBroker
from relay.resilience import Backoff, guarded
from relay.scheduler import Scheduler
from relay.store import PostgresStore
from relay.worker import Handler, Worker

# Connections a worker holds beyond one for each job it runs at once.
POOL_MARGIN = 2


def pool_size(args: argparse.Namespace, settings: Settings) -> int | None:
    """PostgreSQL connections for this process; None keeps the psycopg default.

    A job keeps its connection for as long as its handler runs, so a worker with fewer
    connections than ``--concurrency`` runs only that many jobs at once.
    """
    if args.command != "worker":
        return settings.pool_size
    explicit: int | None = args.pool_size if args.pool_size is not None else settings.pool_size
    return explicit if explicit is not None else args.concurrency + POOL_MARGIN


def _positive_int(value: str) -> int:
    try:
        number = int(value)
        if number > 0:
            return number
    except ValueError:
        pass
    raise argparse.ArgumentTypeError("must be a positive integer")


def _handler(value: str) -> Handler:
    try:
        return get_handler(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(str(exc)) from exc


def _positive_float(value: str) -> float:
    try:
        number = float(value)
        if math.isfinite(number) and number > 0:
            return number
    except ValueError:
        pass
    raise argparse.ArgumentTypeError("must be a positive, finite number")


@dataclass(frozen=True)
class CronSpec:
    name: str
    expr: str
    job_type: str


class _CronAction(argparse.Action):
    def __call__(
        self,
        parser: argparse.ArgumentParser,
        namespace: argparse.Namespace,
        values: str | Sequence[Any] | None,
        option_string: str | None = None,
    ) -> None:
        name, expr, job_type = cast(Sequence[str], values)
        if not croniter.is_valid(expr):
            parser.error(f"argument --cron: invalid cron expression: {expr!r}")
        specs: list[CronSpec] = list(getattr(namespace, self.dest, None) or [])
        if any(spec.name == name for spec in specs):
            parser.error(f"argument --cron: duplicate name: {name!r}")
        specs.append(CronSpec(name, expr, job_type))
        setattr(namespace, self.dest, specs)


def _cron_job(queue: str, job_type: str) -> Callable[[], Job]:
    def make_job() -> Job:
        return Job(queue=queue, payload={"type": job_type})

    return make_job


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="relay", description="Run Relay services")
    commands = parser.add_subparsers(dest="command", required=True)
    api = commands.add_parser("api", help="serve the HTTP API")
    api.add_argument("--host", default="127.0.0.1")
    api.add_argument("--port", type=_positive_int, default=8000)
    api.add_argument(
        "--rate",
        type=_positive_float,
        default=None,
        help="tokens per second for each client and queue (RELAY_RATE_LIMIT, default 200)",
    )
    api.add_argument(
        "--burst",
        type=_positive_int,
        default=None,
        help="token bucket capacity (RELAY_RATE_BURST, default 400)",
    )
    worker = commands.add_parser("worker", help="run a job worker")
    worker.add_argument("--queue", default=None)
    worker.add_argument("--handler", type=_handler, default=get_handler("noop"))
    worker.add_argument("--concurrency", type=_positive_int, default=8)
    worker.add_argument("--metrics-port", type=_positive_int, default=None)
    worker.add_argument(
        "--pool-size",
        type=_positive_int,
        default=None,
        help=f"PostgreSQL connections (RELAY_POOL_SIZE, default --concurrency + {POOL_MARGIN})",
    )
    worker.add_argument(
        "--timeout",
        type=_positive_float,
        default=None,
        help="seconds a job may run before it fails (RELAY_JOB_TIMEOUT_S, default 30)",
    )
    reaper = commands.add_parser("reaper", help="reclaim stale jobs")
    reaper.add_argument(
        "--queue",
        action="append",
        default=None,
        help="reclaim only this queue; repeatable (default: every queue)",
    )
    reaper.add_argument("--metrics-port", type=_positive_int, default=None)
    scheduler = commands.add_parser("scheduler", help="promote scheduled jobs and fire cron jobs")
    scheduler.add_argument(
        "--cron",
        action=_CronAction,
        nargs=3,
        metavar=("NAME", "EXPR", "JOB_TYPE"),
        help="enqueue a job with payload {'type': JOB_TYPE} on each EXPR slot; repeatable",
    )
    return parser


class _Server(uvicorn.Server):
    @contextmanager
    def capture_signals(self) -> Iterator[None]:
        # The shared event owns signal handling for every runtime mode.
        yield


async def _serve(server: uvicorn.Server, stop: asyncio.Event) -> None:
    async def request_shutdown() -> None:
        await stop.wait()
        server.should_exit = True

    shutdown = asyncio.create_task(request_shutdown())
    try:
        await server.serve()
    finally:
        shutdown.cancel()
        await asyncio.gather(shutdown, return_exceptions=True)


@asynccontextmanager
async def _metrics_server(port: int, registry: CollectorRegistry) -> AsyncIterator[None]:
    http_server, thread = start_http_server(port, registry=registry)
    try:
        yield
    finally:
        await asyncio.to_thread(http_server.shutdown)
        http_server.server_close()
        await asyncio.to_thread(thread.join)


async def until_ready(
    name: str, stop: asyncio.Event, step: Callable[[], Awaitable[object]]
) -> bool:
    """Retry a startup step while its backend is unreachable; False if stopped first."""
    backoff = Backoff()
    while not stop.is_set():
        if await guarded(name, stop, backoff, step):
            return True
    return False


async def run(args: argparse.Namespace, settings: Settings) -> None:
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)

    redis = Redis.from_url(settings.redis_url)
    size = pool_size(args, settings)
    try:
        async with AsyncConnectionPool(
            settings.postgres_dsn,
            open=False,
            check=AsyncConnectionPool.check_connection,
            min_size=4 if size is None else size,  # 4 is psycopg's default
            max_size=size,
        ) as pool:
            store = PostgresStore(pool)
            if not await until_ready("schema", stop, store.create_schema):
                return
            broker = RedisStreamsBroker(redis)
            deduper = EnqueueDeduper(redis)
            registry = CollectorRegistry()
            metrics = Metrics(registry=registry)
            if args.command == "api":
                app = create_app(
                    broker,
                    deduper=deduper,
                    limiter=TokenBucketLimiter(redis),
                    rate=args.rate if args.rate is not None else settings.rate_limit,
                    burst=args.burst if args.burst is not None else settings.rate_burst,
                    dead_letters=store,
                    metrics=metrics,
                )
                server = _Server(uvicorn.Config(app, host=args.host, port=args.port))
                await _serve(server, stop)
            elif args.command == "worker":
                if not await until_ready("effects table", stop, lambda: ensure_effects_table(pool)):
                    return
                worker = Worker(
                    broker,
                    args.handler,
                    consumer=settings.consumer,
                    queue=args.queue or settings.queue,
                    timeout=args.timeout if args.timeout is not None else settings.job_timeout_s,
                    completions=store,
                    dead_letters=store,
                    metrics=metrics,
                )
                async with _metrics_server(args.metrics_port or settings.metrics_port, registry):
                    await PriorityDispatcher(worker, concurrency=args.concurrency).run(stop)
            elif args.command == "reaper":
                reaper = Reaper(
                    broker,
                    args.queue,
                    min_idle_ms=settings.visibility_ms,
                    dead_letters=store,
                    completions=store,
                    metrics=metrics,
                )
                async with _metrics_server(args.metrics_port or settings.metrics_port, registry):
                    await reaper.run_forever(stop)
            else:
                scheduler = Scheduler(broker, deduper=deduper)
                for spec in args.cron or []:
                    job_factory = _cron_job(settings.queue, spec.job_type)
                    scheduler.add_cron(spec.name, spec.expr, job_factory)
                await scheduler.run_forever(stop)
    finally:
        await redis.aclose()
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.remove_signal_handler(sig)


def main(argv: Sequence[str] | None = None) -> None:
    args = build_parser().parse_args(argv)
    try:
        settings = Settings.from_env()
    except ValueError as exc:
        sys.exit(f"relay: {exc}")
    asyncio.run(run(args, settings))
