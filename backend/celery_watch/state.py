"""In-memory model of the cluster, updated by parsed events and inspect polls."""

from __future__ import annotations

from collections import OrderedDict
from collections.abc import Mapping
from dataclasses import asdict, dataclass

from .events import Event, TaskEvent, WorkerEvent

FINAL_STATES = frozenset({"SUCCESS", "FAILURE", "REVOKED", "REJECTED"})

STATE_FOR_KIND = {
    "sent": "PENDING",
    "received": "RECEIVED",
    "started": "STARTED",
    "succeeded": "SUCCESS",
    "failed": "FAILURE",
    "retried": "RETRY",
    "revoked": "REVOKED",
    "rejected": "REJECTED",
}

# Outcomes that feed the rate / runtime metrics.
METRIC_KINDS = frozenset({"succeeded", "failed", "retried"})


@dataclass(slots=True)
class TaskRecord:
    id: str
    name: str | None = None
    state: str = "PENDING"
    worker: str | None = None
    queue: str | None = None
    args: str | None = None
    kwargs: str | None = None
    retries: int = 0
    sent_at: float | None = None
    received_at: float | None = None
    started_at: float | None = None
    finished_at: float | None = None
    runtime: float | None = None
    exception: str | None = None
    traceback: str | None = None
    updated_at: float = 0.0
    retried_as: str | None = None
    revoke_requested: bool = False

    def to_dict(self, include_traceback: bool = False) -> dict:
        data = asdict(self)
        if not include_traceback:
            data.pop("traceback")
        return data


@dataclass(slots=True)
class WorkerRecord:
    hostname: str
    status: str = "online"
    first_seen: float = 0.0
    last_seen: float = 0.0
    freq: float | None = None
    active: int = 0
    processed: int = 0
    reserved: int | None = None
    loadavg: tuple[float, ...] | None = None
    sw_ident: str | None = None
    sw_ver: str | None = None
    offline_reason: str | None = None
    offline_since: float | None = None

    def to_dict(self) -> dict:
        data = asdict(self)
        data["loadavg"] = list(self.loadavg) if self.loadavg else None
        return data


@dataclass(frozen=True, slots=True)
class AppliedOutcome:
    """What a task event contributed to metrics, if anything."""

    kind: str
    task_id: str
    name: str
    runtime: float | None


class ClusterState:
    def __init__(self, max_tasks: int = 5000) -> None:
        self.max_tasks = max_tasks
        self.tasks: OrderedDict[str, TaskRecord] = OrderedDict()
        self.workers: dict[str, WorkerRecord] = {}

    # -- events -----------------------------------------------------------------

    def apply(self, event: Event, now: float) -> AppliedOutcome | None:
        if isinstance(event, WorkerEvent):
            self._apply_worker(event, now)
            return None
        return self._apply_task(event, now)

    def _touch_worker(self, hostname: str, now: float) -> WorkerRecord:
        worker = self.workers.get(hostname)
        if worker is None:
            worker = WorkerRecord(hostname=hostname, first_seen=now, last_seen=now)
            self.workers[hostname] = worker
        worker.last_seen = now
        if worker.status != "online":
            worker.status = "online"
            worker.offline_reason = None
            worker.offline_since = None
        return worker

    def _apply_worker(self, event: WorkerEvent, now: float) -> None:
        if event.kind == "offline":
            worker = self.workers.get(event.hostname)
            if worker is None:
                worker = WorkerRecord(hostname=event.hostname, first_seen=now, last_seen=now)
                self.workers[event.hostname] = worker
            worker.status = "offline"
            worker.offline_reason = "shutdown"
            worker.offline_since = now
            worker.active = 0
            return
        worker = self._touch_worker(event.hostname, now)
        if event.freq is not None:
            worker.freq = event.freq
        if event.active is not None:
            worker.active = event.active
        if event.processed is not None:
            worker.processed = event.processed
        if event.loadavg is not None:
            worker.loadavg = event.loadavg
        if event.sw_ident:
            worker.sw_ident = event.sw_ident
        if event.sw_ver:
            worker.sw_ver = event.sw_ver

    def _get_task(self, task_id: str) -> TaskRecord:
        record = self.tasks.get(task_id)
        if record is None:
            record = TaskRecord(id=task_id)
            self.tasks[task_id] = record
            while len(self.tasks) > self.max_tasks:
                self.tasks.popitem(last=False)
        else:
            self.tasks.move_to_end(task_id)
        return record

    def _apply_task(self, event: TaskEvent, now: float) -> AppliedOutcome | None:
        if event.hostname and event.kind != "sent":
            self._touch_worker(event.hostname, now)

        record = self._get_task(event.task_id)
        record.updated_at = now
        for field in ("name", "args", "kwargs", "queue"):
            value = getattr(event, field)
            if value is not None:
                setattr(record, field, value)

        new_state = STATE_FOR_KIND[event.kind]
        stale = (
            record.state in FINAL_STATES
            and new_state not in FINAL_STATES
            and record.finished_at is not None
            and event.timestamp <= record.finished_at
        )
        if stale:
            # An earlier lifecycle event delivered after the final one: keep the final state.
            return None

        record.state = new_state
        kind = event.kind
        if kind == "sent":
            record.sent_at = event.timestamp
        elif kind == "received":
            record.received_at = event.timestamp
            if event.retries is not None:
                record.retries = event.retries
            if event.hostname:
                record.worker = event.hostname
        elif kind == "started":
            record.started_at = event.timestamp
            if event.hostname:
                record.worker = event.hostname
        elif kind == "succeeded":
            record.finished_at = event.timestamp
            record.runtime = event.runtime
            record.exception = None
            record.traceback = None
        elif kind == "failed":
            record.finished_at = event.timestamp
            record.exception = event.exception
            record.traceback = event.traceback
        elif kind == "retried":
            record.exception = event.exception
            record.traceback = event.traceback
            record.retries += 1
        elif kind in ("revoked", "rejected"):
            record.finished_at = event.timestamp

        if kind in METRIC_KINDS:
            return AppliedOutcome(
                kind=kind,
                task_id=record.id,
                name=record.name or "unknown",
                runtime=event.runtime if kind == "succeeded" else None,
            )
        return None

    # -- periodic maintenance ---------------------------------------------------

    def mark_stale_workers(self, now: float, timeout: float) -> list[str]:
        """Flag workers whose last heartbeat is older than ``timeout`` as offline."""
        lost = []
        for worker in self.workers.values():
            if worker.status == "online" and now - worker.last_seen > timeout:
                worker.status = "offline"
                worker.offline_reason = "heartbeat timeout"
                worker.offline_since = now
                worker.active = 0
                lost.append(worker.hostname)
        return lost

    def forget_workers(self, now: float, after: float) -> list[str]:
        gone = [
            w.hostname
            for w in self.workers.values()
            if w.status == "offline"
            and w.offline_since is not None
            and now - w.offline_since > after
        ]
        for hostname in gone:
            del self.workers[hostname]
        return gone

    def apply_inspect(self, data: Mapping[str, Mapping[str, int]], now: float) -> None:
        """Merge an inspect poll: ``{hostname: {"active": n, "reserved": n}}``."""
        for hostname, counts in data.items():
            worker = self._touch_worker(hostname, now)
            if "active" in counts:
                worker.active = int(counts["active"])
            if "reserved" in counts:
                worker.reserved = int(counts["reserved"])

    # -- queries ----------------------------------------------------------------

    def online_workers(self) -> list[str]:
        return sorted(h for h, w in self.workers.items() if w.status == "online")

    def failures(self, limit: int = 50) -> list[TaskRecord]:
        failed = [t for t in self.tasks.values() if t.state == "FAILURE"]
        failed.sort(key=lambda t: t.finished_at or 0.0, reverse=True)
        return failed[:limit]

    def state_counts(self) -> dict[str, int]:
        counts: dict[str, int] = {}
        for task in self.tasks.values():
            counts[task.state] = counts.get(task.state, 0) + 1
        return counts
