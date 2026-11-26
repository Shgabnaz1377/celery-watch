from celery_watch.events import parse_event
from celery_watch.state import ClusterState


def apply_all(state, raws, now=100.0):
    return [state.apply(parse_event(raw), now) for raw in raws]


def test_task_lifecycle_and_outcome(events):
    state = ClusterState()
    outcomes = apply_all(state, events.lifecycle("app.add", runtime=1.5))
    record = state.tasks["task-1"]
    assert record.state == "SUCCESS"
    assert record.name == "app.add"
    assert record.worker == "w1@host"
    assert record.runtime == 1.5
    assert outcomes[:2] == [None, None]
    assert outcomes[2].kind == "succeeded"
    assert outcomes[2].runtime == 1.5


def test_failure_keeps_exception_and_traceback(events):
    state = ClusterState()
    apply_all(state, events.lifecycle("app.add", outcome="failed"))
    record = state.tasks["task-1"]
    assert record.state == "FAILURE"
    assert record.exception == "ValueError('boom')"
    assert "Traceback" in record.traceback
    assert "traceback" not in record.to_dict()
    assert record.to_dict(include_traceback=True)["traceback"]
    assert [t.id for t in state.failures()] == ["task-1"]


def test_late_started_event_does_not_undo_success(events, clock):
    state = ClusterState()
    tid = events.new_id()
    received = events.task("received", tid, name="x")
    started = events.task("started", tid)
    clock.advance(2)
    succeeded = events.task("succeeded", tid, runtime=2.0)
    apply_all(state, [received, succeeded, started])
    assert state.tasks[tid].state == "SUCCESS"


def test_retry_then_success(events, clock):
    state = ClusterState()
    tid = events.new_id()
    apply_all(state, [events.task("received", tid, name="x"), events.task("started", tid)])
    out = state.apply(parse_event(events.task("retried", tid, exception="IOError()")), 100)
    assert out.kind == "retried"
    assert state.tasks[tid].state == "RETRY"
    clock.advance(5)
    apply_all(
        state,
        [
            events.task("received", tid, retries=1),
            events.task("started", tid),
            events.task("succeeded", tid, runtime=0.1),
        ],
    )
    assert state.tasks[tid].state == "SUCCESS"
    assert state.tasks[tid].retries == 1


def test_unknown_task_name_is_reported_as_unknown(events):
    state = ClusterState()
    out = state.apply(parse_event(events.task("succeeded", "orphan", runtime=1.0)), 1)
    assert out.name == "unknown"


def test_task_store_is_bounded(events):
    state = ClusterState(max_tasks=3)
    for _ in range(5):
        apply_all(state, events.lifecycle("x"))
    assert list(state.tasks) == ["task-3", "task-4", "task-5"]


def test_worker_heartbeat_offline_and_staleness(events):
    state = ClusterState()
    state.apply(parse_event(events.worker("online")), 0)
    state.apply(parse_event(events.worker("heartbeat", active=2, processed=9, freq=2.0)), 5)
    worker = state.workers["w1@host"]
    assert (worker.status, worker.active, worker.processed) == ("online", 2, 9)

    assert state.mark_stale_workers(now=19, timeout=15) == []
    assert state.mark_stale_workers(now=21, timeout=15) == ["w1@host"]
    assert worker.status == "offline"
    assert worker.offline_reason == "heartbeat timeout"
    assert state.online_workers() == []

    # Any event from the worker brings it back.
    state.apply(parse_event(events.worker("heartbeat")), 30)
    assert worker.status == "online"

    state.apply(parse_event(events.worker("offline")), 40)
    assert (worker.status, worker.offline_reason) == ("offline", "shutdown")
    assert state.forget_workers(now=100, after=3600) == []
    assert state.forget_workers(now=4000, after=3600) == ["w1@host"]
    assert state.workers == {}


def test_task_events_keep_worker_alive(events):
    state = ClusterState()
    apply_all(state, events.lifecycle("x", hostname="w2@host"), now=50)
    assert state.workers["w2@host"].last_seen == 50


def test_apply_inspect_sets_reserved_and_active():
    state = ClusterState()
    state.apply_inspect({"w1@host": {"active": 1, "reserved": 4}}, now=10)
    worker = state.workers["w1@host"]
    assert (worker.active, worker.reserved, worker.status) == (1, 4, "online")


def test_state_counts(events):
    state = ClusterState()
    apply_all(state, events.lifecycle("x"))
    apply_all(state, events.lifecycle("x", outcome="failed"))
    apply_all(state, events.lifecycle("x", outcome="started"))
    assert state.state_counts() == {"SUCCESS": 1, "FAILURE": 1, "STARTED": 1}
