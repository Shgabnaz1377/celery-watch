import pytest
from fastapi.testclient import TestClient

from celery_watch.alerts import AlertRule
from celery_watch.app import create_app


@pytest.fixture
def monitor(make_monitor):
    rule = AlertRule(name="backlog", kind="queue_length", queue="celery", threshold=10)
    return make_monitor(rules=[rule])


@pytest.fixture
def client(monitor):
    with TestClient(create_app(monitor, start_background=False)) as c:
        yield c


@pytest.fixture
def seeded(monitor, fakes, events):
    source = fakes["source"]
    source.push(events.worker("online", hostname="w1@host"))
    source.push(events.worker("heartbeat", hostname="w1@host", active=1, processed=3))
    for runtime in (0.1, 0.2, 0.3, 0.4):
        for raw in events.lifecycle("app.add", runtime=runtime):
            source.push(raw)
    for raw in events.lifecycle(
        "app.charge", outcome="failed", args="(42,)", kwargs="{'currency': 'EUR'}"
    ):
        source.push(raw)
    fakes["probe"].values = {"celery": 25, "reports": 3}
    monitor.tick()
    return monitor


def test_health(client):
    body = client.get("/api/health").json()
    assert body["status"] == "ok"
    assert body["source"] == {"kind": "fake", "connected": True}
    assert body["history"] == "memory"


def test_overview_snapshot(client, seeded):
    body = client.get("/api/overview").json()
    assert body["queues"] == {"celery": 25, "reports": 3}
    assert body["workers"][0]["hostname"] == "w1@host"
    assert body["metrics"]["finished"] == 5
    assert body["metrics"]["failure_rate"] == pytest.approx(0.2)
    assert body["by_task"]["app.add"]["runtime"]["p50"] == pytest.approx(0.25)
    assert body["alerts"][0]["status"] == "firing"
    assert body["task_states"] == {"SUCCESS": 4, "FAILURE": 1}


def test_workers_and_queues(client, seeded):
    workers = client.get("/api/workers").json()
    assert workers[0]["active"] == 1
    assert workers[0]["processed"] == 3
    assert client.get("/api/queues").json() == {"celery": 25, "reports": 3}


def test_queue_history(client, seeded, clock, fakes, monitor):
    clock.advance(2)
    fakes["probe"].values = {"celery": 30, "reports": 0}
    monitor.tick()
    series = client.get("/api/queues/history", params={"seconds": 60}).json()
    assert [p["queues"]["celery"] for p in series] == [25, 30]
    bucketed = client.get("/api/queues/history", params={"seconds": 60, "bucket": 3600}).json()
    assert len(bucketed) == 1
    assert bucketed[0]["queues"]["celery"] == 30
    assert client.get("/api/queues/history", params={"seconds": 0}).status_code == 422


def test_metrics_endpoint(client, seeded):
    body = client.get("/api/metrics", params={"window": 60}).json()
    assert body["overall"]["window_seconds"] == 60
    assert set(body["by_task"]) == {"app.add", "app.charge"}
    assert client.get("/api/metrics", params={"window": 10_000}).status_code == 422


def test_failed_tasks_and_detail(client, seeded):
    failed = client.get("/api/tasks/failed").json()
    assert len(failed) == 1
    assert failed[0]["name"] == "app.charge"
    assert "traceback" not in failed[0]
    detail = client.get(f"/api/tasks/{failed[0]['id']}").json()
    assert detail["traceback"].startswith("Traceback")
    assert client.get("/api/tasks/missing").status_code == 404


def test_retry_endpoint(client, seeded, fakes):
    task_id = client.get("/api/tasks/failed").json()[0]["id"]
    response = client.post(f"/api/tasks/{task_id}/retry")
    assert response.status_code == 202
    new_id = response.json()["new_task_id"]
    assert fakes["controller"].sent[0]["args"] == (42,)
    assert fakes["controller"].sent[0]["kwargs"] == {"currency": "EUR"}
    assert client.get(f"/api/tasks/{task_id}").json()["retried_as"] == new_id

    again = client.post(f"/api/tasks/{task_id}/retry")
    assert again.status_code == 409
    assert client.post("/api/tasks/missing/retry").status_code == 404


def test_retry_of_successful_task_conflicts(client, seeded):
    assert client.post("/api/tasks/task-1/retry").status_code == 409


def test_revoke_endpoint(client, monitor, fakes, events):
    task_id = events.new_id()
    fakes["source"].push(events.task("received", task_id, name="slow"))
    response = client.post(f"/api/tasks/{task_id}/revoke", json={"terminate": True})
    assert response.status_code == 202
    assert fakes["controller"].revoked == [{"id": task_id, "terminate": True, "signal": "SIGTERM"}]
    # No body is fine too.
    other = events.new_id()
    fakes["source"].push(events.task("received", other, name="slow"))
    assert client.post(f"/api/tasks/{other}/revoke").status_code == 202
    bad = client.post(f"/api/tasks/{other}/revoke", json={"signal": "SIGNOPE"})
    assert bad.status_code == 422


def test_alerts_endpoint(client, seeded):
    body = client.get("/api/alerts").json()
    assert body["rules"][0]["name"] == "backlog"
    assert body["rules"][0]["condition"] == "queue celery > 10"
    assert body["events"][0]["status"] == "firing"
    assert body["webhook"] is None


def test_websocket_sends_snapshot_on_connect_and_refresh(client, seeded, fakes, events):
    with client.websocket_connect("/ws") as ws:
        first = ws.receive_json()
        assert first["type"] == "snapshot"
        assert first["data"]["queues"]["celery"] == 25

        for raw in events.lifecycle("app.add", outcome="failed"):
            fakes["source"].push(raw)
        ws.send_text("refresh")
        second = ws.receive_json()
        assert len(second["data"]["failures"]) == 2
