"""The Monitor ties events, metrics, alerts and storage together.

Threading model: the event source calls :meth:`Monitor.ingest` from its own thread, and
the tick loop calls :meth:`Monitor.tick` from a worker thread. All state mutation happens
under one lock; blocking I/O (Redis, inspect, controller calls) happens outside it.
"""

from __future__ import annotations

import logging
import threading
import time
from collections import deque
from collections.abc import Callable, Mapping, Sequence
from typing import Any

from .actions import UnrecoverableArguments, recover_call
from .alerts import AlertContext, AlertEvaluator, AlertRule, Transition, WebhookNotifier
from .config import Settings
from .events import EventParseError, parse_event
from .metrics import Outcome, QueueHistory, TaskMetrics, bucketize
from .sources import Controller, EventSource, Inspector, QueueProbe
from .state import FINAL_STATES, ClusterState, TaskRecord
from .storage import HistoryStore

log = logging.getLogger(__name__)


class TaskNotFound(LookupError):
    pass


class ActionRejected(RuntimeError):
    pass


class Monitor:
    def __init__(
        self,
        settings: Settings,
        *,
        source: EventSource,
        queue_probe: QueueProbe,
        inspector: Inspector | None = None,
        controller: Controller | None = None,
        rules: Sequence[AlertRule] = (),
        notifier: WebhookNotifier | None = None,
        store: HistoryStore | None = None,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self.settings = settings
        self.source = source
        self.queue_probe = queue_probe
        self.inspector = inspector
        self.controller = controller
        self.notifier = notifier
        self.store = store
        self.clock = clock

        retention = max([settings.window_seconds, *(r.window_seconds for r in rules)])
        self.state = ClusterState(max_tasks=settings.max_tasks)
        self.metrics = TaskMetrics(retention_seconds=retention)
        self.queue_history = QueueHistory(retention_seconds=settings.history_seconds)
        self.alerts = AlertEvaluator(list(rules))
        self.alert_log: deque[dict] = deque(maxlen=200)

        self._lock = threading.RLock()
        self._pending_outcomes: list[tuple[str, Outcome]] = []
        self._last_prune = 0.0
        self.started_at = clock()
        self.counters = {"events": 0, "ignored": 0, "parse_errors": 0, "ticks": 0}
        self.probe_error: str | None = None
        self.inspect_error: str | None = None
        self.last_inspect: float | None = None

    # -- lifecycle -----------------------------------------------------------------

    def start_source(self) -> None:
        self.source.start(self.ingest)

    def stop_source(self) -> None:
        self.source.stop()

    def close(self) -> None:
        if self.store is not None:
            self.store.close()

    # -- ingestion -----------------------------------------------------------------

    def ingest(self, raw: Mapping[str, Any]) -> None:
        """Entry point for raw Celery events. Safe to call from any thread."""
        try:
            event = parse_event(raw)
        except EventParseError as exc:
            with self._lock:
                self.counters["parse_errors"] += 1
            log.debug("dropping malformed event: %s", exc)
            return
        with self._lock:
            if event is None:
                self.counters["ignored"] += 1
                return
            self.counters["events"] += 1
            now = self.clock()
            applied = self.state.apply(event, now)
            if applied is not None:
                outcome = self.metrics.record(now, applied.name, applied.kind, applied.runtime)
                if self.store is not None:
                    self._pending_outcomes.append((applied.task_id, outcome))

    # -- periodic work ------------------------------------------------------------------

    def poll_inspect(self) -> None:
        if self.inspector is None:
            return
        try:
            data = self.inspector.poll()
        except Exception as exc:  # broker problems must not kill the loop
            self.inspect_error = f"{type(exc).__name__}: {exc}"
            return
        with self._lock:
            now = self.clock()
            self.state.apply_inspect(data, now)
            self.inspect_error = None
            self.last_inspect = now

    def tick(self) -> list[Transition]:
        """Sample queues, expire workers, evaluate alerts and persist. Returns alert changes."""
        try:
            lengths = self.queue_probe.lengths()
            self.probe_error = None
        except Exception as exc:
            lengths = None
            self.probe_error = f"{type(exc).__name__}: {exc}"

        with self._lock:
            now = self.clock()
            self.counters["ticks"] += 1
            if lengths is not None:
                self.queue_history.add(now, lengths)
            self.state.mark_stale_workers(now, self.settings.worker_timeout)
            self.state.forget_workers(now, self.settings.worker_forget_after)
            self.metrics.prune(now)

            ctx = AlertContext(
                queue_lengths=lengths if lengths is not None else {},
                online_workers=self.state.online_workers(),
                outcome_counts=lambda window: self.metrics.counts(now, window),
            )
            transitions = self.alerts.evaluate(now, ctx)
            for t in transitions:
                self.alert_log.appendleft(
                    {
                        "at": t.at,
                        "rule": t.rule,
                        "status": t.status,
                        "severity": t.severity,
                        "value": t.value,
                        "message": t.message,
                    }
                )
            outcomes, self._pending_outcomes = self._pending_outcomes, []

        if self.store is not None:
            self._persist(now, lengths, outcomes, transitions)
        return transitions

    def _persist(
        self,
        now: float,
        lengths: Mapping[str, int] | None,
        outcomes: list[tuple[str, Outcome]],
        transitions: list[Transition],
    ) -> None:
        assert self.store is not None
        try:
            if lengths is not None:
                self.store.write_queue_sample(now, lengths)
            if outcomes:
                self.store.write_outcomes(outcomes)
            for t in transitions:
                self.store.write_alert(t)
            if now - self._last_prune > 3600:
                self.store.prune(now - self.settings.sqlite_retention_hours * 3600)
                self._last_prune = now
        except Exception:  # history is best effort
            log.exception("failed to write history")

    async def notify(self, transition: Transition) -> None:
        if self.notifier is not None:
            await self.notifier.send(transition)

    # -- queries -----------------------------------------------------------------------

    def workers(self) -> list[dict]:
        with self._lock:
            return [w.to_dict() for _, w in sorted(self.state.workers.items())]

    def queues(self) -> dict[str, int]:
        with self._lock:
            latest = self.queue_history.latest()
        return {q: latest.get(q, 0) for q in self.settings.queues} | latest

    def queue_series(self, seconds: float, bucket_seconds: float | None = None) -> list[dict]:
        now = self.clock()
        since = now - seconds
        if seconds > self.settings.history_seconds and self.store is not None:
            return self.store.queue_history(since, bucket_seconds or max(seconds / 300, 1))
        with self._lock:
            samples = self.queue_history.since(since)
        if bucket_seconds:
            return bucketize(samples, bucket_seconds)
        return [{"ts": ts, "queues": q} for ts, q in samples]

    def metrics_summary(self, window: float | None = None) -> dict:
        window = window or self.settings.window_seconds
        with self._lock:
            now = self.clock()
            return {
                "overall": self.metrics.summary(
                    now, window, observed_seconds=now - self.started_at
                ),
                "by_task": self.metrics.by_task(now, window, now - self.started_at),
            }

    def failures(self, limit: int = 50) -> list[dict]:
        with self._lock:
            return [t.to_dict() for t in self.state.failures(limit)]

    def task(self, task_id: str) -> dict:
        with self._lock:
            record = self.state.tasks.get(task_id)
            if record is None:
                raise TaskNotFound(task_id)
            return record.to_dict(include_traceback=True)

    def alert_status(self) -> dict:
        with self._lock:
            rules = self.alerts.status()
            events = list(self.alert_log)
        if self.store is not None:
            events = self.store.alert_events(limit=100)
        return {
            "rules": rules,
            "events": events,
            "webhook": self.notifier.status() if self.notifier else None,
        }

    def health(self) -> dict:
        with self._lock:
            counters = dict(self.counters)
        return {
            "status": "ok" if self.probe_error is None else "degraded",
            "uptime_seconds": round(self.clock() - self.started_at, 1),
            "source": self.source.status(),
            "probe_error": self.probe_error,
            "inspect_error": self.inspect_error,
            "last_inspect": self.last_inspect,
            "history": "sqlite" if self.store is not None else "memory",
            "counters": counters,
        }

    def snapshot(self) -> dict:
        """Everything the dashboard needs, pushed over the WebSocket each tick."""
        with self._lock:
            now = self.clock()
            latest = self.queue_history.latest()
            return {
                "ts": now,
                "workers": [w.to_dict() for _, w in sorted(self.state.workers.items())],
                "queues": {q: latest.get(q, 0) for q in self.settings.queues} | latest,
                "metrics": self.metrics.summary(
                    now, self.settings.window_seconds, observed_seconds=now - self.started_at
                ),
                "by_task": self.metrics.by_task(
                    now, self.settings.window_seconds, now - self.started_at
                ),
                "failures": [t.to_dict() for t in self.state.failures(25)],
                "task_states": self.state.state_counts(),
                "alerts": self.alerts.status(),
                "health": {
                    "probe_error": self.probe_error,
                    "source": self.source.status(),
                    "events": self.counters["events"],
                },
            }

    # -- actions -------------------------------------------------------------------------

    def _record(self, task_id: str) -> TaskRecord:
        record = self.state.tasks.get(task_id)
        if record is None:
            raise TaskNotFound(task_id)
        return record

    def retry_task(self, task_id: str) -> str:
        """Re-send a failed task with its original arguments. Returns the new task id."""
        if self.controller is None:
            raise ActionRejected("actions are not available with this source")
        with self._lock:
            record = self._record(task_id)
            if record.state != "FAILURE":
                raise ActionRejected(f"only failed tasks can be retried (state is {record.state})")
            if record.retried_as:
                raise ActionRejected(f"already retried as {record.retried_as}")
            if not record.name:
                raise ActionRejected("task name is unknown (task-received event was missed)")
            name, args_repr, kwargs_repr, queue = (
                record.name,
                record.args,
                record.kwargs,
                record.queue,
            )
        try:
            args, kwargs = recover_call(args_repr, kwargs_repr)
        except UnrecoverableArguments as exc:
            raise ActionRejected(str(exc)) from exc
        new_id = self.controller.send_task(name, args, kwargs, queue)
        with self._lock:
            record.retried_as = new_id
        return new_id

    def revoke_task(self, task_id: str, terminate: bool = False, signal: str = "SIGTERM") -> None:
        if self.controller is None:
            raise ActionRejected("actions are not available with this source")
        with self._lock:
            record = self._record(task_id)
            if record.state in FINAL_STATES:
                raise ActionRejected(f"task already finished ({record.state})")
        self.controller.revoke(task_id, terminate, signal)
        with self._lock:
            record.revoke_requested = True
