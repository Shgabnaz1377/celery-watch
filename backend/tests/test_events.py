import pytest

from celery_watch.events import (
    MAX_TRACEBACK_CHARS,
    EventParseError,
    TaskEvent,
    WorkerEvent,
    parse_event,
)


def test_parses_task_succeeded():
    event = parse_event(
        {
            "type": "task-succeeded",
            "uuid": "abc",
            "timestamp": 1700000000.5,
            "hostname": "celery@a",
            "runtime": "0.25",
            "result": "'ok'",
            "clock": 42,
        }
    )
    assert event == TaskEvent(
        kind="succeeded", task_id="abc", timestamp=1700000000.5, hostname="celery@a", runtime=0.25
    )


def test_parses_task_received_with_arguments_and_queue_from_routing_key():
    event = parse_event(
        {
            "type": "task-received",
            "uuid": "abc",
            "timestamp": 1,
            "name": "app.add",
            "args": "(1, 2)",
            "kwargs": "{'x': 3}",
            "retries": 2,
            "routing_key": "math",
        }
    )
    assert isinstance(event, TaskEvent)
    assert (event.kind, event.name, event.args, event.kwargs) == (
        "received",
        "app.add",
        "(1, 2)",
        "{'x': 3}",
    )
    assert event.retries == 2
    assert event.queue == "math"


def test_non_string_args_are_kept_as_repr():
    event = parse_event({"type": "task-sent", "uuid": "a", "timestamp": 1, "args": [1, 2]})
    assert event.args == "[1, 2]"


def test_parses_worker_heartbeat():
    event = parse_event(
        {
            "type": "worker-heartbeat",
            "hostname": "celery@a",
            "timestamp": 10,
            "freq": 2.0,
            "active": 3,
            "processed": 120,
            "loadavg": [0.5, 0.25, 0.125],
            "sw_ident": "py-celery",
            "sw_ver": "5.4.0",
        }
    )
    assert event == WorkerEvent(
        kind="heartbeat",
        hostname="celery@a",
        timestamp=10.0,
        freq=2.0,
        active=3,
        processed=120,
        loadavg=(0.5, 0.25, 0.12),
        sw_ident="py-celery",
        sw_ver="5.4.0",
    )


@pytest.mark.parametrize("etype", ["worker-online", "worker-offline"])
def test_parses_worker_lifecycle(etype):
    event = parse_event({"type": etype, "hostname": "h", "timestamp": 1})
    assert isinstance(event, WorkerEvent)
    assert event.kind == etype.split("-")[1]


def test_unknown_event_types_are_ignored():
    assert parse_event({"type": "task-custom-progress", "uuid": "x", "timestamp": 1}) is None
    assert parse_event({"timestamp": 1}) is None


@pytest.mark.parametrize(
    "raw",
    [
        {"type": "task-started", "timestamp": 1},  # no uuid
        {"type": "task-started", "uuid": "", "timestamp": 1},
        {"type": "task-started", "uuid": "a"},  # no timestamp
        {"type": "task-succeeded", "uuid": "a", "timestamp": 1, "runtime": "fast"},
        {"type": "worker-heartbeat", "timestamp": 1},  # no hostname
        {"type": "worker-heartbeat", "hostname": "h", "timestamp": 1, "active": True},
        {"type": "worker-heartbeat", "hostname": "h", "timestamp": 1, "loadavg": 3},
    ],
)
def test_malformed_known_events_raise(raw):
    with pytest.raises(EventParseError):
        parse_event(raw)


def test_non_mapping_raises():
    with pytest.raises(EventParseError):
        parse_event(["task-started"])


def test_long_tracebacks_keep_the_tail():
    tb = "x" * (MAX_TRACEBACK_CHARS + 100) + "ValueError: end"
    event = parse_event({"type": "task-failed", "uuid": "a", "timestamp": 1, "traceback": tb})
    assert len(event.traceback) == MAX_TRACEBACK_CHARS
    assert event.traceback.endswith("ValueError: end")
