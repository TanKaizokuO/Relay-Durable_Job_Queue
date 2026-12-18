"""Start each `relay` subcommand against the test services and stop it with SIGTERM."""

import asyncio
import os
import signal
import socket
import sys
from collections.abc import Awaitable, Callable
from uuid import uuid4

import httpx
import pytest
from conftest import Services
from redis.asyncio import Redis

from relay.cli import build_parser, run
from relay.config import Settings
from relay.jobs import Job, Status
from relay.redis_broker import RedisStreamsBroker

pytestmark = pytest.mark.integration

_COMMANDS = ["api", "worker", "reaper", "scheduler"]
_STARTUP_S = 30.0


def _free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port: int = probe.getsockname()[1]
        return port


async def _listening(port: int) -> bool:
    try:
        _, writer = await asyncio.open_connection("127.0.0.1", port)
    except OSError:
        return False
    writer.close()
    await writer.wait_closed()
    return True


async def _until(check: Callable[[], Awaitable[bool]]) -> None:
    async with asyncio.timeout(_STARTUP_S):
        while not await check():  # noqa: ASYNC110
            await asyncio.sleep(0.1)


def _argv(command: str, port: int) -> list[str]:
    match command:
        case "api":
            return ["api", "--port", str(port)]
        case "worker" | "reaper":
            return [command, "--metrics-port", str(port)]
        case _:
            return ["scheduler"]


async def _ready(command: str, port: int, services: Services) -> None:
    """Wait until the service is doing its job, which each command shows differently."""
    if command != "scheduler":
        await _until(lambda: _listening(port))
        return
    # The scheduler is ready once it has promoted a job that was due a moment after enqueue.
    async with Redis.from_url(services.redis_url) as redis:
        broker = RedisStreamsBroker(redis)
        job = Job(queue=f"smoke-{uuid4().hex}", run_at=broker.now() + 0.5)
        await broker.enqueue(job)

        async def promoted() -> bool:
            view = await broker.get(job.id)
            return view is not None and view.status is Status.QUEUED

        await _until(promoted)


@pytest.mark.parametrize("command", _COMMANDS)
async def test_subcommand_runs_in_process_and_stops_on_sigterm(
    services: Services, command: str
) -> None:
    port = _free_port()
    args = build_parser().parse_args(_argv(command, port))
    settings = Settings(
        redis_url=services.redis_url,
        postgres_dsn=services.postgres_dsn,
        queue=f"smoke-{uuid4().hex}",
        consumer=f"smoke-{command}",
    )
    task = asyncio.create_task(run(args, settings))
    try:
        await _ready(command, port, services)
        if command == "api":
            async with httpx.AsyncClient() as client:
                assert (await client.get(f"http://127.0.0.1:{port}/healthz")).status_code == 200
        elif command in ("worker", "reaper"):
            async with httpx.AsyncClient() as client:
                response = await client.get(f"http://127.0.0.1:{port}/metrics")
            assert response.status_code == 200
        os.kill(os.getpid(), signal.SIGTERM)
        await asyncio.wait_for(task, timeout=30)
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
    assert task.exception() is None


@pytest.mark.parametrize("command", _COMMANDS)
async def test_subcommand_process_exits_cleanly_on_sigterm(
    services: Services, command: str
) -> None:
    port = _free_port()
    environment = {
        **os.environ,
        "RELAY_REDIS_URL": services.redis_url,
        "RELAY_POSTGRES_DSN": services.postgres_dsn,
        "RELAY_QUEUE": f"smoke-{uuid4().hex}",
    }
    process = await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        "relay",
        *_argv(command, port),
        env=environment,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.STDOUT,
    )
    try:
        await _ready(command, port, services)
        process.send_signal(signal.SIGTERM)
        output, _ = await asyncio.wait_for(process.communicate(), timeout=30)
        assert process.returncode == 0, output.decode(errors="replace")[-2000:]
    finally:
        if process.returncode is None:
            process.kill()
            await process.wait()
