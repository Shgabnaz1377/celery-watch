"""A self-contained simulated cluster (``CW_SOURCE=synthetic``).

It produces the same raw event dicts a real Celery cluster would, so the whole monitor
and dashboard can be exercised without Redis or workers. One object plays all four
roles: event source, queue probe, inspector and controller.
"""

from __future__ import annotations

import math
import random
import threading
import time
import uuid
from collections import deque
from dataclasses import dataclass, field

from .sources import Emit


@dataclass(frozen=True, slots=True)
class TaskType:
    name: str
    queue: str
    weight: float
    mean_runtime: float
    failure_rate: float
    retry_rate: float = 0.0


TASK_TYPES = (
    TaskType("demo.process_order", "celery", 5, 0.4, 0.05),
    TaskType("demo.send_email", "celery", 4, 0.2, 0.02, retry_rate=0.08),
    TaskType("demo.flaky_sync", "celery", 2, 0.6, 0.25),
    TaskType("demo.generate_report", "reports", 1, 3.0, 0.08),
)


@dataclass(slots=True)
class _Job:
    id: str
    type: TaskType
    args: tuple
    retries: int = 0


@dataclass(slots=True)
class _Running:
    job: _Job
    worker: str
    started: float
    finishes: float


@dataclass(slots=True)
class _Worker:
    hostname: str
    queues: tuple[str, ...]
    concurrency: int
    processed: int = 0
    running: list[_Running] = field(default_factory=list)
    online: bool = True
    next_heartbeat: float = 0.0


class SyntheticCluster:
    def __init__(self, *, seed: int | None = None, speed: float = 1.0) -> None:
        self._rng = random.Random(seed)
        self._speed = speed
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._emit: Emit | None = None
        self._backlog: dict[str, deque[_Job]] = {"celery": deque(), "reports": deque()}
        self._workers = [
            _Worker("synthetic-a@demo", ("celery",), concurrency=3),
            _Worker("synthetic-b@demo", ("celery", "reports"), concurrency=2),
        ]
        self._revoked: set[str] = set()
        self._started_at = time.time()
        self._counter = 0

    # -- EventSource -------------------------------------------------------------

    def start(self, emit: Emit) -> None:
        if self._thread is not None:
            return
        self._emit = emit
        self._stop.clear()
        now = time.time()
        for worker in self._workers:
            self._send("worker-online", now, hostname=worker.hostname, freq=2.0)
        self._thread = threading.Thread(target=self._run, name="synthetic", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=5)
            self._thread = None

    def status(self) -> dict:
        return {"kind": "synthetic", "connected": self._thread is not None}

    # -- QueueProbe / Inspector ----------------------------------------------------

    def lengths(self) -> dict[str, int]:
        with self._lock:
            return {queue: len(jobs) for queue, jobs in self._backlog.items()}

    def poll(self) -> dict[str, dict[str, int]]:
        with self._lock:
            return {
                w.hostname: {"active": len(w.running), "reserved": 0}
                for w in self._workers
                if w.online
            }

    # -- Controller ----------------------------------------------------------------

    def send_task(self, name: str, args: tuple, kwargs: dict, queue: str | None) -> str:
        task_type = next((t for t in TASK_TYPES if t.name == name), TASK_TYPES[0])
        job = _Job(id=str(uuid.uuid4()), type=task_type, args=tuple(args))
        with self._lock:
            self._backlog[queue or task_type.queue].append(job)
        self._send_sent(job, time.time())
        return job.id

    def revoke(self, task_id: str, terminate: bool, signal: str) -> None:
        with self._lock:
            self._revoked.add(task_id)

    # -- simulation ------------------------------------------------------------------

    def _send(self, etype: str, ts: float, **fields: object) -> None:
        if self._emit is not None:
            self._emit({"type": etype, "timestamp": ts, **fields})

    def _send_sent(self, job: _Job, now: float) -> None:
        self._send(
            "task-sent",
            now,
            uuid=job.id,
            name=job.type.name,
            args=repr(job.args),
            kwargs="{}",
            queue=job.type.queue,
            retries=job.retries,
        )

    def _arrival_rate(self, now: float) -> float:
        """Tasks per second: a slow wave plus occasional bursts that build a backlog."""
        t = (now - self._started_at) * self._speed
        base = 3.0 + 2.5 * math.sin(t / 45.0)
        burst = 12.0 if (t % 180) < 25 else 0.0
        return max(0.5, base + burst)

    def _produce(self, now: float, dt: float) -> None:
        expected = self._arrival_rate(now) * dt
        count = int(expected) + (1 if self._rng.random() < expected % 1 else 0)
        weights = [t.weight for t in TASK_TYPES]
        for _ in range(count):
            task_type = self._rng.choices(TASK_TYPES, weights=weights)[0]
            self._counter += 1
            job = _Job(id=str(uuid.uuid4()), type=task_type, args=(self._counter,))
            self._backlog[task_type.queue].append(job)
            self._send_sent(job, now)

    def _toggle_outage(self, now: float) -> None:
        # Every ~6 minutes worker b "crashes" for 40 seconds (no offline event, just silence).
        t = (now - self._started_at) * self._speed
        worker = self._workers[1]
        should_be_online = (t % 360) < 320
        if should_be_online and not worker.online:
            worker.online = True
            self._send("worker-online", now, hostname=worker.hostname, freq=2.0)
        elif not should_be_online and worker.online:
            worker.online = False
            for running in worker.running:
                self._backlog[running.job.type.queue].appendleft(running.job)
            worker.running.clear()

    def _finish(self, worker: _Worker, running: _Running, now: float) -> None:
        job = running.job
        runtime = now - running.started
        worker.processed += 1
        roll = self._rng.random()
        if roll < job.type.retry_rate and job.retries < 3:
            self._send(
                "task-retried",
                now,
                uuid=job.id,
                hostname=worker.hostname,
                exception="ConnectionError('smtp server busy')",
                traceback="Traceback (most recent call last):\n  ...\nConnectionError",
            )
            job.retries += 1
            self._backlog[job.type.queue].append(job)
            return
        if roll < job.type.retry_rate + job.type.failure_rate:
            exc = self._rng.choice(
                [
                    "ValueError('bad payload')",
                    "TimeoutError('upstream timed out')",
                    "KeyError('sku')",
                ]
            )
            self._send(
                "task-failed",
                now,
                uuid=job.id,
                hostname=worker.hostname,
                exception=exc,
                traceback=f'Traceback (most recent call last):\n  File "tasks.py"\n{exc}',
            )
            return
        self._send(
            "task-succeeded",
            now,
            uuid=job.id,
            hostname=worker.hostname,
            runtime=round(runtime, 4),
            result="'ok'",
        )

    def _work(self, now: float) -> None:
        for worker in self._workers:
            if not worker.online:
                continue
            still_running = []
            for running in worker.running:
                if running.job.id in self._revoked:
                    self._send(
                        "task-revoked",
                        now,
                        uuid=running.job.id,
                        hostname=worker.hostname,
                        terminated=True,
                    )
                elif now >= running.finishes:
                    self._finish(worker, running, now)
                else:
                    still_running.append(running)
            worker.running = still_running
            while len(worker.running) < worker.concurrency:
                job = self._next_job(worker)
                if job is None:
                    break
                if job.id in self._revoked:
                    self._send("task-revoked", now, uuid=job.id, hostname=worker.hostname)
                    continue
                runtime = self._rng.lognormvariate(math.log(job.type.mean_runtime), 0.6)
                if self._rng.random() < 0.02:
                    runtime *= 8  # the occasional very slow task
                runtime /= self._speed
                self._send(
                    "task-received",
                    now,
                    uuid=job.id,
                    hostname=worker.hostname,
                    name=job.type.name,
                    args=repr(job.args),
                    kwargs="{}",
                    retries=job.retries,
                )
                self._send("task-started", now, uuid=job.id, hostname=worker.hostname)
                worker.running.append(_Running(job, worker.hostname, now, now + runtime))
            if now >= worker.next_heartbeat:
                worker.next_heartbeat = now + 2.0
                self._send(
                    "worker-heartbeat",
                    now,
                    hostname=worker.hostname,
                    freq=2.0,
                    active=len(worker.running),
                    processed=worker.processed,
                    loadavg=[round(self._rng.uniform(0.2, 2.5), 2) for _ in range(3)],
                    sw_ident="py-celery",
                    sw_ver="5.4.0",
                )

    def _next_job(self, worker: _Worker) -> _Job | None:
        # Each worker throttles itself a little so bursts really do pile up in the queue.
        if self._rng.random() < 0.35:
            return None
        for queue in worker.queues:
            if self._backlog[queue]:
                return self._backlog[queue].popleft()
        return None

    def _run(self) -> None:
        last = time.time()
        while not self._stop.wait(0.25):
            now = time.time()
            with self._lock:
                self._toggle_outage(now)
                self._produce(now, now - last)
                self._work(now)
            last = now
