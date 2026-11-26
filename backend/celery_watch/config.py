"""Runtime configuration, read from environment variables prefixed with ``CW_``."""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass

SOURCES = ("celery", "synthetic")


def _split(value: str) -> tuple[str, ...]:
    return tuple(part.strip() for part in value.split(",") if part.strip())


def _positive(name: str, value: float) -> float:
    if value <= 0:
        raise ValueError(f"{name} must be > 0, got {value}")
    return value


@dataclass(frozen=True, slots=True)
class Settings:
    broker_url: str = "redis://localhost:6379/0"
    source: str = "celery"
    queues: tuple[str, ...] = ("celery",)
    window_seconds: float = 300.0
    history_seconds: float = 3600.0
    tick_seconds: float = 2.0
    inspect_seconds: float = 10.0
    worker_timeout: float = 15.0
    worker_forget_after: float = 3600.0
    max_tasks: int = 5000
    sqlite_path: str | None = None
    sqlite_retention_hours: float = 168.0
    alerts_file: str | None = None
    webhook_url: str | None = None
    cors_origins: tuple[str, ...] = ()
    host: str = "0.0.0.0"
    port: int = 8000

    def __post_init__(self) -> None:
        if self.source not in SOURCES:
            raise ValueError(f"CW_SOURCE must be one of {SOURCES}, got {self.source!r}")
        for name in (
            "window_seconds",
            "history_seconds",
            "tick_seconds",
            "inspect_seconds",
            "worker_timeout",
            "worker_forget_after",
            "sqlite_retention_hours",
        ):
            _positive(name, getattr(self, name))
        if self.max_tasks < 1:
            raise ValueError("max_tasks must be >= 1")
        if not self.queues:
            raise ValueError("at least one queue must be configured (CW_QUEUES)")

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> Settings:
        env = os.environ if env is None else env

        def get(key: str) -> str | None:
            value = env.get(f"CW_{key}")
            return value if value not in (None, "") else None

        kwargs: dict[str, object] = {}
        for key, field, conv in (
            ("BROKER_URL", "broker_url", str),
            ("SOURCE", "source", str),
            ("QUEUES", "queues", _split),
            ("WINDOW_SECONDS", "window_seconds", float),
            ("HISTORY_SECONDS", "history_seconds", float),
            ("TICK_SECONDS", "tick_seconds", float),
            ("INSPECT_SECONDS", "inspect_seconds", float),
            ("WORKER_TIMEOUT", "worker_timeout", float),
            ("WORKER_FORGET_AFTER", "worker_forget_after", float),
            ("MAX_TASKS", "max_tasks", int),
            ("SQLITE_PATH", "sqlite_path", str),
            ("SQLITE_RETENTION_HOURS", "sqlite_retention_hours", float),
            ("ALERTS_FILE", "alerts_file", str),
            ("WEBHOOK_URL", "webhook_url", str),
            ("CORS_ORIGINS", "cors_origins", _split),
            ("HOST", "host", str),
            ("PORT", "port", int),
        ):
            raw = get(key)
            if raw is not None:
                try:
                    kwargs[field] = conv(raw)
                except ValueError as exc:
                    raise ValueError(f"invalid value for CW_{key}: {raw!r}") from exc
        return cls(**kwargs)  # type: ignore[arg-type]
