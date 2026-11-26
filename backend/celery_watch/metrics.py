"""Rolling-window aggregation: percentiles, outcome rates, queue depth history."""

from __future__ import annotations

import math
from collections import deque
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass

OUTCOMES = ("succeeded", "failed", "retried")


def percentile(values: Sequence[float], q: float) -> float | None:
    """Percentile with linear interpolation between closest ranks (numpy's default).

    Returns ``None`` for an empty sequence.
    """
    if not 0 <= q <= 100:
        raise ValueError(f"percentile must be within [0, 100], got {q}")
    if not values:
        return None
    ordered = sorted(values)
    if len(ordered) == 1:
        return float(ordered[0])
    rank = (len(ordered) - 1) * q / 100.0
    low = math.floor(rank)
    high = min(low + 1, len(ordered) - 1)
    fraction = rank - low
    return float(ordered[low] + (ordered[high] - ordered[low]) * fraction)


def runtime_stats(runtimes: Sequence[float]) -> dict[str, float | int | None]:
    if not runtimes:
        return {"count": 0, "mean": None, "p50": None, "p90": None, "p99": None, "max": None}
    return {
        "count": len(runtimes),
        "mean": sum(runtimes) / len(runtimes),
        "p50": percentile(runtimes, 50),
        "p90": percentile(runtimes, 90),
        "p99": percentile(runtimes, 99),
        "max": float(max(runtimes)),
    }


@dataclass(frozen=True, slots=True)
class Outcome:
    ts: float
    name: str
    kind: str
    runtime: float | None = None


class TaskMetrics:
    """Keeps task outcomes for ``retention_seconds`` and summarises any sub-window of it."""

    def __init__(self, retention_seconds: float) -> None:
        if retention_seconds <= 0:
            raise ValueError("retention_seconds must be > 0")
        self.retention_seconds = retention_seconds
        self._outcomes: deque[Outcome] = deque()

    def __len__(self) -> int:
        return len(self._outcomes)

    def record(self, ts: float, name: str, kind: str, runtime: float | None = None) -> Outcome:
        if kind not in OUTCOMES:
            raise ValueError(f"unknown outcome {kind!r}")
        outcome = Outcome(ts=ts, name=name, kind=kind, runtime=runtime)
        # Events normally arrive in order; tolerate small reordering by inserting from the right.
        if self._outcomes and self._outcomes[-1].ts > ts:
            items = list(self._outcomes)
            index = len(items)
            while index > 0 and items[index - 1].ts > ts:
                index -= 1
            self._outcomes.insert(index, outcome)
        else:
            self._outcomes.append(outcome)
        return outcome

    def prune(self, now: float) -> None:
        cutoff = now - self.retention_seconds
        while self._outcomes and self._outcomes[0].ts < cutoff:
            self._outcomes.popleft()

    def _window(self, now: float, window_seconds: float) -> Iterable[Outcome]:
        if window_seconds <= 0:
            raise ValueError("window_seconds must be > 0")
        cutoff = now - min(window_seconds, self.retention_seconds)
        # Iterate from the newest end and stop once we leave the window.
        for outcome in reversed(self._outcomes):
            if outcome.ts < cutoff:
                break
            if outcome.ts <= now:
                yield outcome

    def counts(self, now: float, window_seconds: float, name: str | None = None) -> dict[str, int]:
        counts = dict.fromkeys(OUTCOMES, 0)
        for outcome in self._window(now, window_seconds):
            if name is None or outcome.name == name:
                counts[outcome.kind] += 1
        return counts

    def summary(
        self,
        now: float,
        window_seconds: float,
        name: str | None = None,
        observed_seconds: float | None = None,
    ) -> dict:
        """Counts, rates and runtime percentiles for outcomes in ``(now - window, now]``.

        ``observed_seconds`` is how long data has actually been collected; while it is
        shorter than the window, throughput is divided by it instead of the full window.
        """
        counts = dict.fromkeys(OUTCOMES, 0)
        runtimes: list[float] = []
        for outcome in self._window(now, window_seconds):
            if name is not None and outcome.name != name:
                continue
            counts[outcome.kind] += 1
            if outcome.kind == "succeeded" and outcome.runtime is not None:
                runtimes.append(outcome.runtime)
        return _summarise(counts, runtimes, window_seconds, observed_seconds)

    def by_task(
        self, now: float, window_seconds: float, observed_seconds: float | None = None
    ) -> dict[str, dict]:
        grouped: dict[str, tuple[dict[str, int], list[float]]] = {}
        for outcome in self._window(now, window_seconds):
            counts, runtimes = grouped.setdefault(outcome.name, (dict.fromkeys(OUTCOMES, 0), []))
            counts[outcome.kind] += 1
            if outcome.kind == "succeeded" and outcome.runtime is not None:
                runtimes.append(outcome.runtime)
        return {
            name: _summarise(counts, runtimes, window_seconds, observed_seconds)
            for name, (counts, runtimes) in sorted(grouped.items())
        }


def _summarise(
    counts: Mapping[str, int],
    runtimes: Sequence[float],
    window: float,
    observed: float | None = None,
) -> dict:
    span = max(1.0, min(window, observed)) if observed is not None else window
    finished = counts["succeeded"] + counts["failed"]
    attempts = finished + counts["retried"]
    return {
        "window_seconds": window,
        "succeeded": counts["succeeded"],
        "failed": counts["failed"],
        "retried": counts["retried"],
        "finished": finished,
        "failure_rate": counts["failed"] / finished if finished else None,
        "retry_rate": counts["retried"] / attempts if attempts else None,
        "throughput_per_min": finished * 60.0 / span,
        "runtime": runtime_stats(runtimes),
    }


class QueueHistory:
    """Time series of queue lengths, one sample per tick."""

    def __init__(self, retention_seconds: float) -> None:
        self.retention_seconds = retention_seconds
        self._samples: deque[tuple[float, dict[str, int]]] = deque()

    def __len__(self) -> int:
        return len(self._samples)

    def add(self, ts: float, lengths: Mapping[str, int]) -> None:
        self._samples.append((ts, dict(lengths)))
        cutoff = ts - self.retention_seconds
        while self._samples and self._samples[0][0] < cutoff:
            self._samples.popleft()

    def latest(self) -> dict[str, int]:
        return dict(self._samples[-1][1]) if self._samples else {}

    def since(self, since: float) -> list[tuple[float, dict[str, int]]]:
        return [(ts, dict(lengths)) for ts, lengths in self._samples if ts >= since]


def bucketize(
    samples: Iterable[tuple[float, Mapping[str, int]]], bucket_seconds: float
) -> list[dict]:
    """Downsample queue samples into fixed buckets, keeping the max length per queue.

    Max (not mean) is used because a backlog spike is what an operator wants to see.
    """
    if bucket_seconds <= 0:
        raise ValueError("bucket_seconds must be > 0")
    buckets: dict[int, dict[str, int]] = {}
    for ts, lengths in samples:
        key = int(ts // bucket_seconds)
        bucket = buckets.setdefault(key, {})
        for queue, length in lengths.items():
            bucket[queue] = max(bucket.get(queue, 0), length)
    return [
        {"ts": key * bucket_seconds, "queues": queues} for key, queues in sorted(buckets.items())
    ]
