import asyncio
import json

import httpx
import pytest

from celery_watch.alerts import (
    AlertContext,
    AlertEvaluator,
    AlertRule,
    Transition,
    WebhookNotifier,
    load_config,
    measure,
    parse_rules,
)


def ctx(queues=None, workers=(), counts=None):
    counts = counts or {}
    return AlertContext(
        queue_lengths=queues or {},
        online_workers=list(workers),
        outcome_counts=lambda window: counts,
    )


def backlog_rule(**kw):
    base = {"name": "backlog", "kind": "queue_length", "queue": "celery", "threshold": 100}
    return AlertRule(**(base | kw))


class TestMeasure:
    def test_queue_length(self):
        rule = backlog_rule()
        assert measure(rule, ctx({"celery": 101})).breached
        assert not measure(rule, ctx({"celery": 100})).breached  # strictly greater than
        missing = measure(rule, ctx({"other": 500}))
        assert not missing.breached and missing.value is None

    def test_failure_rate_needs_min_samples(self):
        rule = AlertRule(name="f", kind="failure_rate", threshold=20, min_samples=10)
        few = measure(rule, ctx(counts={"succeeded": 2, "failed": 5}))
        assert not few.breached
        assert few.value is None
        many = measure(rule, ctx(counts={"succeeded": 15, "failed": 5}))
        assert many.breached
        assert many.value == 25.0
        assert not measure(rule, ctx(counts={"succeeded": 16, "failed": 4})).breached

    def test_failure_rate_passes_rule_window(self):
        seen = []
        rule = AlertRule(name="f", kind="failure_rate", threshold=50, window_seconds=42)
        measure(rule, AlertContext({}, [], lambda w: seen.append(w) or {}))
        assert seen == [42]

    def test_worker_missing_by_pattern_and_count(self):
        rule = AlertRule(name="w", kind="worker_missing", worker="reports@*", min_count=2)
        assert measure(rule, ctx(workers=["reports@a", "default@b"])).breached
        assert not measure(rule, ctx(workers=["reports@a", "reports@b"])).breached
        any_worker = AlertRule(name="any", kind="worker_missing")
        assert measure(any_worker, ctx(workers=[])).breached


class TestHysteresis:
    def test_fires_only_after_for_seconds(self):
        ev = AlertEvaluator([backlog_rule(for_seconds=30)])
        high = ctx({"celery": 500})
        assert ev.evaluate(0, high) == []
        assert ev.states["backlog"].status == "pending"
        assert ev.evaluate(29, high) == []
        fired = ev.evaluate(30, high)
        assert [t.status for t in fired] == ["firing"]
        assert fired[0].value == 500
        assert ev.evaluate(60, high) == []  # no repeat while firing
        assert ev.states["backlog"].fired_at == 30

    def test_dip_during_pending_resets_the_timer(self):
        ev = AlertEvaluator([backlog_rule(for_seconds=30)])
        ev.evaluate(0, ctx({"celery": 500}))
        ev.evaluate(20, ctx({"celery": 10}))  # flap: back to ok, nothing sent
        assert ev.states["backlog"].status == "ok"
        assert ev.evaluate(25, ctx({"celery": 500})) == []
        assert ev.evaluate(50, ctx({"celery": 500})) == []  # only 25s since re-breach
        assert [t.status for t in ev.evaluate(55, ctx({"celery": 500}))] == ["firing"]

    def test_zero_for_seconds_fires_immediately_and_resolves_immediately(self):
        ev = AlertEvaluator([backlog_rule()])
        assert [t.status for t in ev.evaluate(0, ctx({"celery": 500}))] == ["firing"]
        assert [t.status for t in ev.evaluate(1, ctx({"celery": 0}))] == ["resolved"]
        assert ev.states["backlog"].status == "ok"

    def test_clear_for_seconds_delays_resolution(self):
        ev = AlertEvaluator([backlog_rule(clear_for_seconds=20)])
        ev.evaluate(0, ctx({"celery": 500}))
        assert ev.evaluate(10, ctx({"celery": 0})) == []
        assert ev.states["backlog"].status == "resolving"
        assert ev.evaluate(29, ctx({"celery": 0})) == []
        assert [t.status for t in ev.evaluate(30, ctx({"celery": 0}))] == ["resolved"]

    def test_rebreach_while_resolving_returns_to_firing_silently(self):
        ev = AlertEvaluator([backlog_rule(clear_for_seconds=20)])
        ev.evaluate(0, ctx({"celery": 500}))
        ev.evaluate(10, ctx({"celery": 0}))
        assert ev.evaluate(15, ctx({"celery": 500})) == []
        state = ev.states["backlog"]
        assert state.status == "firing"
        assert state.since == 0  # still the original firing episode
        # Clearing again restarts the clear timer.
        ev.evaluate(16, ctx({"celery": 0}))
        assert ev.evaluate(35, ctx({"celery": 0})) == []
        assert [t.status for t in ev.evaluate(36, ctx({"celery": 0}))] == ["resolved"]

    def test_rules_are_independent(self):
        ev = AlertEvaluator(
            [backlog_rule(), AlertRule(name="workers", kind="worker_missing", for_seconds=10)]
        )
        out = ev.evaluate(0, ctx({"celery": 500}, workers=[]))
        assert [t.rule for t in out] == ["backlog"]
        out = ev.evaluate(10, ctx({"celery": 500}, workers=[]))
        assert [t.rule for t in out] == ["workers"]
        statuses = {s["name"]: s["status"] for s in ev.status()}
        assert statuses == {"backlog": "firing", "workers": "firing"}


class TestRuleConfig:
    def test_parse_rules(self):
        rules = parse_rules(
            {
                "rule": [
                    {"name": "a", "kind": "queue_length", "queue": "q", "threshold": 5},
                    {"name": "b", "kind": "failure_rate", "threshold": 10, "severity": "critical"},
                ]
            }
        )
        assert [r.name for r in rules] == ["a", "b"]
        assert rules[1].severity == "critical"

    @pytest.mark.parametrize(
        "raw",
        [
            {"name": "x", "kind": "nope"},
            {"name": "x", "kind": "queue_length"},  # missing queue
            {"name": "x", "kind": "failure_rate", "threshold": 0},
            {"name": "x", "kind": "failure_rate", "threshold": 150},
            {"name": "x", "kind": "worker_missing", "min_count": 0},
            {"name": "x", "kind": "worker_missing", "for_seconds": -1},
            {"name": "x", "kind": "worker_missing", "severity": "panic"},
            {"name": "x", "kind": "worker_missing", "thresold": 3},  # typo is caught
        ],
    )
    def test_invalid_rules(self, raw):
        with pytest.raises((ValueError, TypeError)):
            parse_rules({"rule": [raw]})

    def test_duplicate_names(self):
        with pytest.raises(ValueError, match="duplicate"):
            parse_rules({"rule": [{"name": "a", "kind": "worker_missing"}] * 2})

    def test_load_toml_file(self, tmp_path):
        path = tmp_path / "alerts.toml"
        path.write_text(
            """
[webhook]
url = "https://hooks.example.test/x"

[[rule]]
name = "backlog"
kind = "queue_length"
queue = "celery"
threshold = 50
for_seconds = 30
"""
        )
        rules, url = load_config(path)
        assert url == "https://hooks.example.test/x"
        assert rules[0].for_seconds == 30
        assert "for 30s" in rules[0].describe()

    def test_example_config_in_repo_is_valid(self):
        from pathlib import Path

        example = Path(__file__).resolve().parents[2] / "alerts.example.toml"
        rules, _ = load_config(example)
        assert {r.kind for r in rules} == {"queue_length", "failure_rate", "worker_missing"}


class TestWebhook:
    def make_transition(self):
        return Transition("backlog", "firing", "warning", 120.0, "queue celery has 120", 0.0)

    def test_posts_json_payload(self):
        received = []

        def handler(request: httpx.Request) -> httpx.Response:
            received.append(json.loads(request.content))
            return httpx.Response(204)

        notifier = WebhookNotifier("https://hooks.test/a", transport=httpx.MockTransport(handler))
        assert asyncio.run(notifier.send(self.make_transition()))
        assert received[0]["rule"] == "backlog"
        assert received[0]["status"] == "firing"
        assert received[0]["at"] == "1970-01-01T00:00:00+00:00"
        assert notifier.status()["sent"] == 1

    def test_failures_are_counted_not_raised(self):
        transport = httpx.MockTransport(lambda request: httpx.Response(500))
        notifier = WebhookNotifier("https://hooks.test/a", transport=transport)
        assert not asyncio.run(notifier.send(self.make_transition()))
        assert notifier.failed == 1
        assert "500" in notifier.last_error
