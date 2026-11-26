from __future__ import annotations

import itertools

import pytest

from celery_watch.config import Settings
from celery_watch.monitor import Monitor
from celery_watch.sources import (
    FakeEventSource,
    RecordingController,
    StaticInspector,
    StaticQueueProbe,
)


class ManualClock:
    def __init__(self, start: float = 1_700_000_000.0) -> None:
        self.now = start

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> float:
        self.now += seconds
        return self.now


class EventFactory:
    """Builds raw Celery-shaped event dicts."""

    def __init__(self, clock: ManualClock) -> None:
        self.clock = clock
        self._ids = itertools.count(1)

    def new_id(self) -> str:
        return f"task-{next(self._ids)}"

    def task(self, etype: str, task_id: str, **fields) -> dict:
        return {
            "type": f"task-{etype}",
            "uuid": task_id,
            "timestamp": self.clock.now,
            "hostname": fields.pop("hostname", "w1@host"),
            **fields,
        }

    def worker(self, etype: str, hostname: str = "w1@host", **fields) -> dict:
        return {
            "type": f"worker-{etype}",
            "hostname": hostname,
            "timestamp": self.clock.now,
            **fields,
        }

    def lifecycle(
        self,
        name: str,
        outcome: str = "succeeded",
        runtime: float = 0.5,
        args: str = "(1, 2)",
        kwargs: str = "{}",
        **extra,
    ) -> list[dict]:
        task_id = self.new_id()
        events = [
            self.task("received", task_id, name=name, args=args, kwargs=kwargs, **extra),
            self.task("started", task_id),
        ]
        if outcome == "succeeded":
            events.append(self.task("succeeded", task_id, runtime=runtime))
        elif outcome == "failed":
            events.append(
                self.task(
                    "failed",
                    task_id,
                    exception="ValueError('boom')",
                    traceback="Traceback...\nValueError: boom",
                )
            )
        elif outcome == "retried":
            events.append(self.task("retried", task_id, exception="IOError()"))
        return events


@pytest.fixture
def clock() -> ManualClock:
    return ManualClock()


@pytest.fixture
def events(clock: ManualClock) -> EventFactory:
    return EventFactory(clock)


@pytest.fixture
def settings() -> Settings:
    return Settings(queues=("celery", "reports"), window_seconds=300, worker_timeout=15)


@pytest.fixture
def fakes():
    return {
        "source": FakeEventSource(),
        "probe": StaticQueueProbe({"celery": 0, "reports": 0}),
        "inspector": StaticInspector(),
        "controller": RecordingController(),
    }


@pytest.fixture
def make_monitor(settings, fakes, clock):
    def factory(**overrides) -> Monitor:
        monitor_settings = overrides.pop("settings", settings)
        kwargs = {
            "source": fakes["source"],
            "queue_probe": fakes["probe"],
            "inspector": fakes["inspector"],
            "controller": fakes["controller"],
            "clock": clock,
        }
        kwargs.update(overrides)
        monitor = Monitor(monitor_settings, **kwargs)
        monitor.start_source()
        return monitor

    return factory
