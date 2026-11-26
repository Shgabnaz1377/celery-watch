import pytest

from celery_watch.alerts import AlertRule
from celery_watch.config import Settings
from celery_watch.monitor import ActionRejected, TaskNotFound
from celery_watch.storage import HistoryStore


def push_all(source, raws):
    for raw in raws:
        source.push(raw)


def test_ingest_counts_and_metrics(make_monitor, fakes, events):
    monitor = make_monitor()
    push_all(fakes["source"], events.lifecycle("app.add", runtime=0.2))
    push_all(fakes["source"], events.lifecycle("app.add", outcome="failed"))
    fakes["source"].push({"type": "task-custom", "uuid": "x", "timestamp": 1})
    fakes["source"].push({"type": "task-started"})

    assert monitor.counters["events"] == 6
    assert monitor.counters["ignored"] == 1
    assert monitor.counters["parse_errors"] == 1
    overall = monitor.metrics_summary()["overall"]
    assert (overall["succeeded"], overall["failed"]) == (1, 1)
    assert overall["failure_rate"] == 0.5


def test_tick_samples_queues_and_expires_workers(make_monitor, fakes, events, clock):
    monitor = make_monitor()
    fakes["source"].push(events.worker("online"))
    fakes["probe"].values = {"celery": 7, "reports": 1}
    monitor.tick()
    assert monitor.queues() == {"celery": 7, "reports": 1}
    assert monitor.workers()[0]["status"] == "online"

    clock.advance(16)
    monitor.tick()
    assert monitor.workers()[0]["status"] == "offline"
    assert len(monitor.queue_series(seconds=60)) == 2


def test_probe_errors_degrade_health_without_crashing(make_monitor, fakes):
    monitor = make_monitor()
    fakes["probe"].error = ConnectionError("redis down")
    assert monitor.tick() == []
    health = monitor.health()
    assert health["status"] == "degraded"
    assert "redis down" in health["probe_error"]


def test_inspect_poll_merges_reserved(make_monitor, fakes):
    monitor = make_monitor()
    fakes["inspector"].data = {"w9@host": {"active": 2, "reserved": 5}}
    monitor.poll_inspect()
    assert monitor.workers()[0]["reserved"] == 5
    assert monitor.health()["last_inspect"] is not None


def test_alert_fires_through_tick(make_monitor, fakes, clock):
    rule = AlertRule(
        name="backlog", kind="queue_length", queue="celery", threshold=10, for_seconds=4
    )
    monitor = make_monitor(rules=[rule])
    fakes["probe"].values = {"celery": 50}
    assert monitor.tick() == []
    clock.advance(2)
    assert monitor.tick() == []
    clock.advance(2)
    transitions = monitor.tick()
    assert [t.status for t in transitions] == ["firing"]
    status = monitor.alert_status()
    assert status["rules"][0]["status"] == "firing"
    assert status["events"][0]["rule"] == "backlog"


def test_failure_rate_rule_uses_its_own_window(fakes, events, clock, make_monitor):
    rule = AlertRule(
        name="fail", kind="failure_rate", threshold=40, window_seconds=900, min_samples=2
    )
    settings = Settings(queues=("celery",), window_seconds=60)
    monitor = make_monitor(settings=settings, rules=[rule])
    assert monitor.metrics.retention_seconds == 900
    push_all(fakes["source"], events.lifecycle("x", outcome="failed"))
    push_all(fakes["source"], events.lifecycle("x", outcome="failed"))
    clock.advance(300)  # outside the 60s dashboard window, inside the rule's 900s window
    assert monitor.metrics_summary()["overall"]["finished"] == 0
    assert [t.status for t in monitor.tick()] == ["firing"]


class TestActions:
    def test_retry_failed_task(self, make_monitor, fakes, events):
        monitor = make_monitor()
        push_all(
            fakes["source"],
            events.lifecycle(
                "app.add", outcome="failed", args="(2, 3)", kwargs="{'fast': True}", queue="math"
            ),
        )
        new_id = monitor.retry_task("task-1")
        sent = fakes["controller"].sent[0]
        assert sent == {
            "id": new_id,
            "name": "app.add",
            "args": (2, 3),
            "kwargs": {"fast": True},
            "queue": "math",
        }
        assert monitor.task("task-1")["retried_as"] == new_id
        with pytest.raises(ActionRejected, match="already retried"):
            monitor.retry_task("task-1")

    def test_retry_rejects_non_failed_and_unknown(self, make_monitor, fakes, events):
        monitor = make_monitor()
        push_all(fakes["source"], events.lifecycle("app.add"))
        with pytest.raises(ActionRejected, match="only failed"):
            monitor.retry_task("task-1")
        with pytest.raises(TaskNotFound):
            monitor.retry_task("nope")

    def test_retry_rejects_truncated_args(self, make_monitor, fakes, events):
        monitor = make_monitor()
        push_all(
            fakes["source"],
            events.lifecycle(
                "x",
                outcome="failed",
                args="('aaaa...",
            ),
        )
        with pytest.raises(ActionRejected, match="literals"):
            monitor.retry_task("task-1")
        assert fakes["controller"].sent == []

    def test_revoke(self, make_monitor, fakes, events):
        monitor = make_monitor()
        tid = events.new_id()
        fakes["source"].push(events.task("received", tid, name="slow"))
        monitor.revoke_task(tid, terminate=True, signal="SIGKILL")
        assert fakes["controller"].revoked == [{"id": tid, "terminate": True, "signal": "SIGKILL"}]
        assert monitor.task(tid)["revoke_requested"] is True
        fakes["source"].push(events.task("revoked", tid))
        with pytest.raises(ActionRejected, match="already finished"):
            monitor.revoke_task(tid)

    def test_actions_need_a_controller(self, make_monitor, fakes, events):
        monitor = make_monitor(controller=None)
        push_all(fakes["source"], events.lifecycle("x", outcome="failed"))
        with pytest.raises(ActionRejected):
            monitor.retry_task("task-1")


def test_sqlite_history_round_trip(make_monitor, fakes, events, clock, settings):
    store = HistoryStore(":memory:")
    rule = AlertRule(name="backlog", kind="queue_length", queue="celery", threshold=1)
    monitor = make_monitor(store=store, rules=[rule])
    push_all(fakes["source"], events.lifecycle("app.add", runtime=0.3))
    push_all(fakes["source"], events.lifecycle("app.add", outcome="failed"))
    for length in (5, 9, 2):
        fakes["probe"].values = {"celery": length, "reports": 0}
        monitor.tick()
        clock.advance(2)

    totals = store.outcome_totals(since=0)
    assert totals == {"app.add": {"succeeded": 1, "failed": 1, "retried": 0}}
    # Longer than in-memory history -> served from SQLite, bucketed.
    series = monitor.queue_series(seconds=settings.history_seconds * 2, bucket_seconds=3600)
    assert len(series) == 1
    assert series[0]["queues"] == {"celery": 9, "reports": 0}
    alert_events = monitor.alert_status()["events"]
    assert [e["status"] for e in alert_events] == ["firing"]

    assert store.prune(before=clock.now + 1) > 0
    assert store.outcome_totals(since=0) == {}
