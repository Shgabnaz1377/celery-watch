"""Parse raw Celery event dicts into small typed records.

Celery publishes events as plain dicts (``{"type": "task-succeeded", "uuid": ..., ...}``).
Fields vary between Celery versions and event types, so parsing is defensive: unknown
event types are ignored (``None``), while known types with missing or malformed
required fields raise :class:`EventParseError`.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

MAX_TRACEBACK_CHARS = 8000

TASK_KINDS = {
    "task-sent": "sent",
    "task-received": "received",
    "task-started": "started",
    "task-succeeded": "succeeded",
    "task-failed": "failed",
    "task-retried": "retried",
    "task-revoked": "revoked",
    "task-rejected": "rejected",
}

WORKER_KINDS = {
    "worker-online": "online",
    "worker-heartbeat": "heartbeat",
    "worker-offline": "offline",
}


class EventParseError(ValueError):
    """Raised when a known event type is missing required fields."""


@dataclass(frozen=True, slots=True)
class TaskEvent:
    kind: str
    task_id: str
    timestamp: float
    hostname: str | None = None
    name: str | None = None
    args: str | None = None
    kwargs: str | None = None
    queue: str | None = None
    retries: int | None = None
    runtime: float | None = None
    exception: str | None = None
    traceback: str | None = None


@dataclass(frozen=True, slots=True)
class WorkerEvent:
    kind: str
    hostname: str
    timestamp: float
    freq: float | None = None
    active: int | None = None
    processed: int | None = None
    loadavg: tuple[float, ...] | None = None
    sw_ident: str | None = None
    sw_ver: str | None = None


Event = TaskEvent | WorkerEvent


def _opt_float(raw: Mapping[str, Any], key: str) -> float | None:
    value = raw.get(key)
    if value is None:
        return None
    try:
        return float(value)
    except (TypeError, ValueError) as exc:
        raise EventParseError(f"field {key!r} is not a number: {value!r}") from exc


def _opt_int(raw: Mapping[str, Any], key: str) -> int | None:
    value = raw.get(key)
    if value is None:
        return None
    if isinstance(value, bool):
        raise EventParseError(f"field {key!r} is not an integer: {value!r}")
    try:
        return int(value)
    except (TypeError, ValueError) as exc:
        raise EventParseError(f"field {key!r} is not an integer: {value!r}") from exc


def _opt_str(raw: Mapping[str, Any], key: str) -> str | None:
    value = raw.get(key)
    if value is None:
        return None
    return value if isinstance(value, str) else repr(value)


def _required_str(raw: Mapping[str, Any], key: str) -> str:
    value = raw.get(key)
    if not isinstance(value, str) or not value:
        raise EventParseError(f"missing required field {key!r}")
    return value


def _timestamp(raw: Mapping[str, Any]) -> float:
    ts = _opt_float(raw, "timestamp")
    if ts is None:
        raise EventParseError("missing required field 'timestamp'")
    return ts


def _loadavg(raw: Mapping[str, Any]) -> tuple[float, ...] | None:
    value = raw.get("loadavg")
    if value is None:
        return None
    try:
        return tuple(round(float(v), 2) for v in value)
    except (TypeError, ValueError) as exc:
        raise EventParseError(f"field 'loadavg' is malformed: {value!r}") from exc


def _parse_task(kind: str, raw: Mapping[str, Any]) -> TaskEvent:
    traceback = _opt_str(raw, "traceback")
    if traceback and len(traceback) > MAX_TRACEBACK_CHARS:
        traceback = traceback[-MAX_TRACEBACK_CHARS:]
    return TaskEvent(
        kind=kind,
        task_id=_required_str(raw, "uuid"),
        timestamp=_timestamp(raw),
        hostname=_opt_str(raw, "hostname"),
        name=_opt_str(raw, "name"),
        args=_opt_str(raw, "args"),
        kwargs=_opt_str(raw, "kwargs"),
        queue=_opt_str(raw, "queue") or _opt_str(raw, "routing_key"),
        retries=_opt_int(raw, "retries"),
        runtime=_opt_float(raw, "runtime"),
        exception=_opt_str(raw, "exception"),
        traceback=traceback,
    )


def _parse_worker(kind: str, raw: Mapping[str, Any]) -> WorkerEvent:
    return WorkerEvent(
        kind=kind,
        hostname=_required_str(raw, "hostname"),
        timestamp=_timestamp(raw),
        freq=_opt_float(raw, "freq"),
        active=_opt_int(raw, "active"),
        processed=_opt_int(raw, "processed"),
        loadavg=_loadavg(raw),
        sw_ident=_opt_str(raw, "sw_ident"),
        sw_ver=_opt_str(raw, "sw_ver"),
    )


def parse_event(raw: Any) -> Event | None:
    """Turn a raw Celery event into a typed event, or ``None`` if the type is not tracked."""
    if not isinstance(raw, Mapping):
        raise EventParseError(f"event must be a mapping, got {type(raw).__name__}")
    etype = raw.get("type")
    if etype in TASK_KINDS:
        return _parse_task(TASK_KINDS[etype], raw)
    if etype in WORKER_KINDS:
        return _parse_worker(WORKER_KINDS[etype], raw)
    return None
