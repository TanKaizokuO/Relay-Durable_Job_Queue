import asyncio

import psycopg
import pytest

from relay.cli import CronSpec, _cron_job, build_parser, pool_size, until_ready
from relay.config import Settings
from relay.handlers import effect_handler, get_handler, noop_handler
from relay.jobs import Job


def test_command_options() -> None:
    parser = build_parser()
    worker = parser.parse_args(
        [
            "worker",
            "--queue",
            "urgent",
            "--handler",
            "effect",
            "--concurrency",
            "3",
            "--metrics-port",
            "9200",
        ]
    )
    assert worker.command == "worker"
    assert worker.queue == "urgent"
    assert worker.handler is effect_handler
    assert worker.concurrency == 3
    assert worker.metrics_port == 9200
    api = parser.parse_args(["api", "--host", "0.0.0.0", "--port", "8080"])
    assert (api.host, api.port) == ("0.0.0.0", 8080)
    reaper = parser.parse_args(["reaper"])
    assert (reaper.command, reaper.queue, reaper.metrics_port) == ("reaper", None, None)
    limited = parser.parse_args(
        ["reaper", "--queue", "emails", "--queue", "billing", "--metrics-port", "9300"]
    )
    assert (limited.queue, limited.metrics_port) == (["emails", "billing"], 9300)
    assert parser.parse_args(["scheduler"]).command == "scheduler"


def test_help(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as exc:
        build_parser().parse_args(["--help"])
    assert exc.value.code == 0
    output = capsys.readouterr().out
    assert all(name in output for name in ("api", "worker", "reaper", "scheduler"))


def test_handler_specs() -> None:
    assert get_handler("noop") is noop_handler
    assert get_handler("effect") is effect_handler
    assert callable(get_handler("delay:10"))
    assert callable(get_handler("effect:10"))
    for spec in (
        "unknown",
        "delay:",
        "delay:-1",
        "delay:nan",
        "effect:",
        "effect:-1",
        "delay:50-",
        "delay:200-50",
    ):
        with pytest.raises(ValueError, match="invalid handler"):
            get_handler(spec)


async def test_delay_handler() -> None:
    await get_handler("delay:0")(Job())


def test_invalid_options() -> None:
    for args in (["worker", "--handler", "delay:-1"], ["worker", "--concurrency", "0"]):
        with pytest.raises(SystemExit):
            build_parser().parse_args(args)


def test_scheduler_cron_options() -> None:
    parser = build_parser()
    assert parser.parse_args(["scheduler"]).cron is None
    args = parser.parse_args(
        [
            "scheduler",
            "--cron",
            "nightly",
            "0 3 * * *",
            "report",
            "--cron",
            "tick",
            "* * * * *",
            "ping",
        ]
    )
    assert args.cron == [
        CronSpec("nightly", "0 3 * * *", "report"),
        CronSpec("tick", "* * * * *", "ping"),
    ]


def test_cron_job_factory_builds_fresh_jobs() -> None:
    make_job = _cron_job("urgent", "report")
    first, second = make_job(), make_job()
    assert first.id != second.id
    assert (first.queue, first.payload) == ("urgent", {"type": "report"})


def test_invalid_cron_options(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit):
        build_parser().parse_args(["scheduler", "--cron", "bad", "not a cron", "report"])
    assert "invalid cron expression" in capsys.readouterr().err
    with pytest.raises(SystemExit):
        build_parser().parse_args(
            ["scheduler", "--cron", "a", "* * * * *", "x", "--cron", "a", "0 * * * *", "y"]
        )
    assert "duplicate name" in capsys.readouterr().err


async def test_until_ready_retries_a_startup_step_until_the_backend_answers() -> None:
    calls = 0

    async def create_schema() -> None:
        nonlocal calls
        calls += 1
        if calls < 3:
            raise psycopg.OperationalError("connection refused")

    assert await until_ready("schema", asyncio.Event(), create_schema)
    assert calls == 3


async def test_until_ready_gives_up_on_shutdown_and_surfaces_bugs() -> None:
    stop = asyncio.Event()
    stop.set()

    async def unreachable() -> None:
        raise AssertionError("must not run once stopped")

    assert not await until_ready("schema", stop, unreachable)

    async def broken() -> None:
        raise ValueError("bug")

    with pytest.raises(ValueError):
        await until_ready("schema", asyncio.Event(), broken)


def test_worker_timeout_and_rate_options() -> None:
    parser = build_parser()
    worker = parser.parse_args(["worker", "--timeout", "2.5"])
    assert worker.timeout == 2.5
    assert parser.parse_args(["worker"]).timeout is None
    api = parser.parse_args(["api", "--rate", "50.5", "--burst", "75"])
    assert (api.rate, api.burst) == (50.5, 75)
    defaults = parser.parse_args(["api"])
    assert (defaults.rate, defaults.burst) == (None, None)
    for args in (
        ["worker", "--timeout", "0"],
        ["worker", "--timeout", "nan"],
        ["worker", "--timeout", "soon"],
        ["api", "--rate", "-1"],
        ["api", "--rate", "inf"],
        ["api", "--burst", "0"],
    ):
        with pytest.raises(SystemExit):
            parser.parse_args(args)


def test_invalid_environment_exits_with_a_message(monkeypatch: pytest.MonkeyPatch) -> None:
    from relay.cli import main

    monkeypatch.setenv("RELAY_RATE_BURST", "0")
    with pytest.raises(SystemExit, match="RELAY_RATE_BURST"):
        main(["api"])


async def test_slow_effect_handler_fails_poison_jobs_before_waiting() -> None:
    handler = get_handler("effect:60000")
    with pytest.raises(RuntimeError, match="poison"):
        await handler(Job(payload={"poison": True}))


@pytest.mark.parametrize(
    ("argv", "configured", "expected"),
    [
        (["worker"], None, 10),
        (["worker", "--concurrency", "16"], None, 18),
        (["worker", "--concurrency", "16"], 7, 7),
        (["worker", "--concurrency", "16", "--pool-size", "4"], 7, 4),
        (["api"], None, None),
        (["reaper"], 7, 7),
    ],
)
def test_pool_size(argv: list[str], configured: int | None, expected: int | None) -> None:
    assert pool_size(build_parser().parse_args(argv), Settings(pool_size=configured)) == expected


async def test_delay_range_handler(monkeypatch: pytest.MonkeyPatch) -> None:
    slept: list[float] = []

    async def record(seconds: float) -> None:
        slept.append(seconds)

    monkeypatch.setattr(asyncio, "sleep", record)
    handler = get_handler("delay:50-200")
    for _ in range(20):
        await handler(Job())
    assert all(0.05 <= seconds <= 0.2 for seconds in slept)
    assert len(set(slept)) > 1
