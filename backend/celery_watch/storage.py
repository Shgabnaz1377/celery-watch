"""Optional SQLite history: queue depth samples, task outcomes and alert transitions."""

from __future__ import annotations

import sqlite3
import threading
from collections.abc import Iterable, Mapping

from .alerts import Transition
from .metrics import Outcome

SCHEMA = """
CREATE TABLE IF NOT EXISTS queue_samples (
    ts REAL NOT NULL,
    queue TEXT NOT NULL,
    length INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_queue_samples_ts ON queue_samples (ts);

CREATE TABLE IF NOT EXISTS task_outcomes (
    ts REAL NOT NULL,
    task_id TEXT NOT NULL,
    name TEXT NOT NULL,
    outcome TEXT NOT NULL,
    runtime REAL
);
CREATE INDEX IF NOT EXISTS idx_task_outcomes_ts ON task_outcomes (ts);

CREATE TABLE IF NOT EXISTS alert_events (
    ts REAL NOT NULL,
    rule TEXT NOT NULL,
    status TEXT NOT NULL,
    severity TEXT NOT NULL,
    value REAL,
    message TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_alert_events_ts ON alert_events (ts);
"""


class HistoryStore:
    def __init__(self, path: str) -> None:
        self.path = path
        self._lock = threading.Lock()
        self._conn = sqlite3.connect(path, check_same_thread=False)
        if path != ":memory:":
            self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.executescript(SCHEMA)

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def write_queue_sample(self, ts: float, lengths: Mapping[str, int]) -> None:
        with self._lock, self._conn:
            self._conn.executemany(
                "INSERT INTO queue_samples (ts, queue, length) VALUES (?, ?, ?)",
                [(ts, queue, int(length)) for queue, length in lengths.items()],
            )

    def write_outcomes(self, rows: Iterable[tuple[str, Outcome]]) -> None:
        """``rows`` are ``(task_id, outcome)`` pairs."""
        with self._lock, self._conn:
            self._conn.executemany(
                "INSERT INTO task_outcomes (ts, task_id, name, outcome, runtime)"
                " VALUES (?, ?, ?, ?, ?)",
                [(o.ts, task_id, o.name, o.kind, o.runtime) for task_id, o in rows],
            )

    def write_alert(self, t: Transition) -> None:
        with self._lock, self._conn:
            self._conn.execute(
                "INSERT INTO alert_events (ts, rule, status, severity, value, message)"
                " VALUES (?, ?, ?, ?, ?, ?)",
                (t.at, t.rule, t.status, t.severity, t.value, t.message),
            )

    def queue_history(self, since: float, bucket_seconds: float) -> list[dict]:
        """Max length per queue per bucket, same shape as :func:`metrics.bucketize`."""
        with self._lock:
            rows = self._conn.execute(
                "SELECT CAST(ts / ? AS INTEGER) AS bucket, queue, MAX(length)"
                " FROM queue_samples WHERE ts >= ? GROUP BY bucket, queue ORDER BY bucket",
                (bucket_seconds, since),
            ).fetchall()
        out: dict[int, dict[str, int]] = {}
        for bucket, queue, length in rows:
            out.setdefault(int(bucket), {})[queue] = int(length)
        return [{"ts": b * bucket_seconds, "queues": q} for b, q in sorted(out.items())]

    def outcome_totals(self, since: float) -> dict[str, dict[str, int]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT name, outcome, COUNT(*) FROM task_outcomes WHERE ts >= ?"
                " GROUP BY name, outcome ORDER BY name",
                (since,),
            ).fetchall()
        totals: dict[str, dict[str, int]] = {}
        for name, outcome, count in rows:
            totals.setdefault(name, {"succeeded": 0, "failed": 0, "retried": 0})[outcome] = count
        return totals

    def alert_events(self, limit: int = 100) -> list[dict]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT ts, rule, status, severity, value, message FROM alert_events"
                " ORDER BY ts DESC LIMIT ?",
                (limit,),
            ).fetchall()
        keys = ("at", "rule", "status", "severity", "value", "message")
        return [dict(zip(keys, row, strict=True)) for row in rows]

    def prune(self, before: float) -> int:
        removed = 0
        with self._lock, self._conn:
            for table in ("queue_samples", "task_outcomes", "alert_events"):
                cur = self._conn.execute(f"DELETE FROM {table} WHERE ts < ?", (before,))
                removed += cur.rowcount
        return removed
