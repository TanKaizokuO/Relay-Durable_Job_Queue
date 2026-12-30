import math
import os
import socket
from dataclasses import dataclass


def _positive_float(name: str, raw: str) -> float:
    try:
        value = float(raw)
    except ValueError:
        value = math.nan
    if not math.isfinite(value) or value <= 0:
        raise ValueError(f"{name} must be a positive number, got {raw!r}")
    return value


def _positive_int(name: str, raw: str) -> int:
    try:
        value = int(raw)
    except ValueError:
        value = 0
    if value <= 0:
        raise ValueError(f"{name} must be a positive integer, got {raw!r}")
    return value


@dataclass(frozen=True)
class Settings:
    redis_url: str = "redis://localhost:6379/0"
    postgres_dsn: str = "postgresql://relay@localhost:5432/relay"
    queue: str = "default"
    consumer: str = socket.gethostname()
    visibility_ms: int = 30000
    metrics_port: int = 9100
    job_timeout_s: float = 30.0
    rate_limit: float = 200.0
    rate_burst: int = 400
    pool_size: int | None = None  # None: each command picks its own

    @classmethod
    def from_env(cls) -> "Settings":
        defaults = cls()
        pool_size = os.getenv("RELAY_POOL_SIZE")
        return cls(
            redis_url=os.getenv("RELAY_REDIS_URL", defaults.redis_url),
            postgres_dsn=os.getenv("RELAY_POSTGRES_DSN", defaults.postgres_dsn),
            queue=os.getenv("RELAY_QUEUE", defaults.queue),
            consumer=os.getenv("RELAY_CONSUMER", defaults.consumer),
            visibility_ms=int(os.getenv("RELAY_VISIBILITY_MS", str(defaults.visibility_ms))),
            metrics_port=int(os.getenv("RELAY_METRICS_PORT", str(defaults.metrics_port))),
            job_timeout_s=_positive_float(
                "RELAY_JOB_TIMEOUT_S", os.getenv("RELAY_JOB_TIMEOUT_S", str(defaults.job_timeout_s))
            ),
            rate_limit=_positive_float(
                "RELAY_RATE_LIMIT", os.getenv("RELAY_RATE_LIMIT", str(defaults.rate_limit))
            ),
            rate_burst=_positive_int(
                "RELAY_RATE_BURST", os.getenv("RELAY_RATE_BURST", str(defaults.rate_burst))
            ),
            pool_size=None if pool_size is None else _positive_int("RELAY_POOL_SIZE", pool_size),
        )
