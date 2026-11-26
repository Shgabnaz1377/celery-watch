"""Interfaces between the monitor and the outside world, plus in-process fakes.

The monitor only talks to these four small protocols, which keeps it testable without a
broker: tests (and the synthetic mode) plug in the fakes defined here.
"""

from __future__ import annotations

import uuid
from collections.abc import Callable, Mapping
from typing import Any, Protocol

Emit = Callable[[Mapping[str, Any]], None]


class EventSource(Protocol):
    def start(self, emit: Emit) -> None: ...

    def stop(self) -> None: ...

    def status(self) -> dict: ...


class QueueProbe(Protocol):
    def lengths(self) -> dict[str, int]: ...


class Inspector(Protocol):
    def poll(self) -> dict[str, dict[str, int]]: ...


class Controller(Protocol):
    def send_task(self, name: str, args: tuple, kwargs: dict, queue: str | None) -> str: ...

    def revoke(self, task_id: str, terminate: bool, signal: str) -> None: ...


class FakeEventSource:
    """Event source driven by the caller: ``push()`` delivers an event immediately."""

    def __init__(self) -> None:
        self._emit: Emit | None = None

    def start(self, emit: Emit) -> None:
        self._emit = emit

    def stop(self) -> None:
        self._emit = None

    def push(self, raw: Mapping[str, Any]) -> None:
        if self._emit is None:
            raise RuntimeError("source not started")
        self._emit(raw)

    def status(self) -> dict:
        return {"kind": "fake", "connected": self._emit is not None}


class StaticQueueProbe:
    def __init__(self, lengths: Mapping[str, int] | None = None) -> None:
        self.values: dict[str, int] = dict(lengths or {})
        self.error: Exception | None = None

    def lengths(self) -> dict[str, int]:
        if self.error is not None:
            raise self.error
        return dict(self.values)


class StaticInspector:
    def __init__(self, data: Mapping[str, Mapping[str, int]] | None = None) -> None:
        self.data = {k: dict(v) for k, v in (data or {}).items()}

    def poll(self) -> dict[str, dict[str, int]]:
        return {k: dict(v) for k, v in self.data.items()}


class RecordingController:
    """Records actions instead of talking to a broker."""

    def __init__(self) -> None:
        self.sent: list[dict] = []
        self.revoked: list[dict] = []

    def send_task(self, name: str, args: tuple, kwargs: dict, queue: str | None) -> str:
        task_id = str(uuid.uuid4())
        self.sent.append(
            {"id": task_id, "name": name, "args": args, "kwargs": kwargs, "queue": queue}
        )
        return task_id

    def revoke(self, task_id: str, terminate: bool, signal: str) -> None:
        self.revoked.append({"id": task_id, "terminate": terminate, "signal": signal})
