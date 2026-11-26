"""Real implementations of the source protocols, backed by Celery and Redis.

Celery and redis are imported lazily so the rest of the package (and the test suite)
does not need a broker library loaded.
"""

from __future__ import annotations

import logging
import threading
import time
from typing import Any

from .sources import Emit

log = logging.getLogger(__name__)

# kombu's Redis transport stores priority sub-queues as "<queue>\x06\x16<priority>".
PRIORITY_SEP = "\x06\x16"
PRIORITY_STEPS = (3, 6, 9)


def make_celery_app(broker_url: str) -> Any:
    from celery import Celery

    return Celery("celery-watch", broker=broker_url)


class CeleryEventSource:
    """Consumes the Celery event stream in a background thread, reconnecting on errors."""

    def __init__(self, app: Any, *, enable_events: bool = True, max_backoff: float = 30.0) -> None:
        self.app = app
        self.enable_events = enable_events
        self.max_backoff = max_backoff
        self._thread: threading.Thread | None = None
        self._stop = threading.Event()
        self._receiver: Any = None
        self.connected = False
        self.last_error: str | None = None
        self.reconnects = 0

    def start(self, emit: Emit) -> None:
        if self._thread is not None:
            return
        self._stop.clear()
        self._thread = threading.Thread(
            target=self._run, args=(emit,), name="celery-events", daemon=True
        )
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._receiver is not None:
            self._receiver.should_stop = True
        if self._thread is not None:
            self._thread.join(timeout=5)
            self._thread = None

    def status(self) -> dict:
        return {
            "kind": "celery",
            "connected": self.connected,
            "last_error": self.last_error,
            "reconnects": self.reconnects,
        }

    def _run(self, emit: Emit) -> None:
        backoff = 1.0
        while not self._stop.is_set():
            try:
                if self.enable_events:
                    # Ask running workers to publish events, in case they were started without -E.
                    self.app.control.enable_events()
                with self.app.connection_for_read() as conn:
                    self._receiver = self.app.events.Receiver(conn, handlers={"*": emit})
                    self.connected = True
                    self.last_error = None
                    backoff = 1.0
                    if self._stop.is_set():
                        break
                    # Blocks until stop() sets should_stop (checked about once a second).
                    # wakeup=True asks every worker for an immediate heartbeat, so the
                    # worker table fills in without waiting a full heartbeat interval.
                    self._receiver.capture(limit=None, timeout=None, wakeup=True)
            except Exception as exc:  # any broker error means reconnect
                self.connected = False
                self.last_error = f"{type(exc).__name__}: {exc}"
                self.reconnects += 1
                log.warning("event stream error (%s), reconnecting in %.0fs", exc, backoff)
                self._stop.wait(backoff)
                backoff = min(backoff * 2, self.max_backoff)
            finally:
                self.connected = False
                self._receiver = None


class RedisQueueProbe:
    """Reads queue depths straight from Redis lists (the Celery Redis transport layout)."""

    def __init__(self, url: str, queues: tuple[str, ...]) -> None:
        import redis

        self.queues = queues
        self._client = redis.Redis.from_url(url, socket_timeout=2, socket_connect_timeout=2)

    def lengths(self) -> dict[str, int]:
        pipe = self._client.pipeline(transaction=False)
        for queue in self.queues:
            pipe.llen(queue)
            for step in PRIORITY_STEPS:
                pipe.llen(f"{queue}{PRIORITY_SEP}{step}")
        results = pipe.execute()
        per_queue = 1 + len(PRIORITY_STEPS)
        return {
            queue: int(sum(results[i * per_queue : (i + 1) * per_queue]))
            for i, queue in enumerate(self.queues)
        }


class CeleryInspector:
    """Polls workers through the remote-control inspect API for active/reserved counts."""

    def __init__(self, app: Any, timeout: float = 1.0) -> None:
        self.app = app
        self.timeout = timeout

    def poll(self) -> dict[str, dict[str, int]]:
        inspect = self.app.control.inspect(timeout=self.timeout)
        active = inspect.active() or {}
        reserved = inspect.reserved() or {}
        out: dict[str, dict[str, int]] = {}
        for hostname in set(active) | set(reserved):
            counts: dict[str, int] = {}
            if hostname in active:
                counts["active"] = len(active[hostname] or [])
            if hostname in reserved:
                counts["reserved"] = len(reserved[hostname] or [])
            out[hostname] = counts
        return out


class CeleryController:
    def __init__(self, app: Any) -> None:
        self.app = app

    def send_task(self, name: str, args: tuple, kwargs: dict, queue: str | None) -> str:
        options = {"queue": queue} if queue else {}
        result = self.app.send_task(name, args=args, kwargs=kwargs, **options)
        return result.id

    def revoke(self, task_id: str, terminate: bool, signal: str) -> None:
        self.app.control.revoke(task_id, terminate=terminate, signal=signal)


def wait_for_broker(app: Any, attempts: int = 30, delay: float = 1.0) -> bool:
    """Best-effort startup check so docker-compose ordering does not matter."""
    for _ in range(attempts):
        try:
            with app.connection_for_read() as conn:
                conn.ensure_connection(max_retries=1)
            return True
        except Exception:
            time.sleep(delay)
    return False
