import socket

import pytest

from relay.config import Settings


@pytest.fixture
def clean_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in (
        "RELAY_REDIS_URL",
        "RELAY_POSTGRES_DSN",
        "RELAY_QUEUE",
        "RELAY_CONSUMER",
        "RELAY_VISIBILITY_MS",
        "RELAY_METRICS_PORT",
        "RELAY_JOB_TIMEOUT_S",
        "RELAY_RATE_LIMIT",
        "RELAY_RATE_BURST",
        "RELAY_POOL_SIZE",
    ):
        monkeypatch.delenv(name, raising=False)


def test_defaults(clean_env: None) -> None:
    assert Settings.from_env() == Settings(
        redis_url="redis://localhost:6379/0",
        postgres_dsn="postgresql://relay@localhost:5432/relay",
        queue="default",
        consumer=socket.gethostname(),
        visibility_ms=30000,
        metrics_port=9100,
    )


def test_environment_overrides(monkeypatch: pytest.MonkeyPatch) -> None:
    values = {
        "RELAY_REDIS_URL": "redis://redis:6379/1",
        "RELAY_POSTGRES_DSN": "postgresql://db/app",
        "RELAY_QUEUE": "urgent",
        "RELAY_CONSUMER": "worker-a",
        "RELAY_VISIBILITY_MS": "1500",
        "RELAY_METRICS_PORT": "9200",
        "RELAY_JOB_TIMEOUT_S": "7.5",
        "RELAY_RATE_LIMIT": "12.5",
        "RELAY_RATE_BURST": "30",
        "RELAY_POOL_SIZE": "20",
    }
    for name, value in values.items():
        monkeypatch.setenv(name, value)
    assert Settings.from_env() == Settings(
        redis_url="redis://redis:6379/1",
        postgres_dsn="postgresql://db/app",
        queue="urgent",
        consumer="worker-a",
        visibility_ms=1500,
        metrics_port=9200,
        job_timeout_s=7.5,
        rate_limit=12.5,
        rate_burst=30,
        pool_size=20,
    )


def test_worker_and_rate_defaults_are_unchanged(clean_env: None) -> None:
    settings = Settings.from_env()
    assert (settings.job_timeout_s, settings.rate_limit, settings.rate_burst) == (30.0, 200.0, 400)


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("RELAY_JOB_TIMEOUT_S", "0"),
        ("RELAY_JOB_TIMEOUT_S", "-1"),
        ("RELAY_JOB_TIMEOUT_S", "nan"),
        ("RELAY_JOB_TIMEOUT_S", "inf"),
        ("RELAY_JOB_TIMEOUT_S", "soon"),
        ("RELAY_RATE_LIMIT", "0"),
        ("RELAY_RATE_LIMIT", "-5"),
        ("RELAY_RATE_LIMIT", "inf"),
        ("RELAY_RATE_BURST", "0"),
        ("RELAY_RATE_BURST", "1.5"),
        ("RELAY_RATE_BURST", "many"),
        ("RELAY_POOL_SIZE", "0"),
        ("RELAY_POOL_SIZE", ""),
    ],
)
def test_invalid_worker_and_rate_values(
    clean_env: None, monkeypatch: pytest.MonkeyPatch, name: str, value: str
) -> None:
    monkeypatch.setenv(name, value)
    with pytest.raises(ValueError, match=name):
        Settings.from_env()
