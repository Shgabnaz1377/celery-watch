import asyncio
import time

import pytest

from celery_watch.__main__ import build_monitor
from celery_watch.app import Hub, create_app
from celery_watch.config import Settings
from celery_watch.synthetic import SyntheticCluster


def test_settings_from_env():
    settings = Settings.from_env(
        {
            "CW_QUEUES": "celery, reports ,",
            "CW_WINDOW_SECONDS": "120",
            "CW_SQLITE_PATH": "",
            "CW_CORS_ORIGINS": "http://localhost:5173",
            "CW_MAX_TASKS": "100",
        }
    )
    assert settings.queues == ("celery", "reports")
    assert settings.window_seconds == 120
    assert settings.sqlite_path is None
    assert settings.cors_origins == ("http://localhost:5173",)
    assert settings.max_tasks == 100


@pytest.mark.parametrize(
    "env",
    [
        {"CW_WINDOW_SECONDS": "abc"},
        {"CW_WINDOW_SECONDS": "0"},
        {"CW_SOURCE": "kafka"},
        {"CW_QUEUES": " , "},
    ],
)
def test_settings_validation(env):
    with pytest.raises(ValueError):
        Settings.from_env(env)


def test_build_monitor_synthetic_with_alerts_file(tmp_path):
    alerts = tmp_path / "alerts.toml"
    alerts.write_text(
        '[webhook]\nurl = "http://hooks.test/x"\n\n[[rule]]\nname = "w"\nkind = "worker_missing"\n'
    )
    settings = Settings(
        source="synthetic", alerts_file=str(alerts), sqlite_path=str(tmp_path / "h.db")
    )
    monitor = build_monitor(settings)
    assert [r.name for r in monitor.alerts.rules] == ["w"]
    assert monitor.notifier.url == "http://hooks.test/x"
    assert monitor.store is not None
    monitor.close()


def test_build_monitor_rejects_non_redis_broker():
    with pytest.raises(SystemExit):
        build_monitor(Settings(broker_url="amqp://guest@localhost//"))


def test_synthetic_cluster_produces_events():
    cluster = SyntheticCluster(seed=1, speed=4.0)
    received = []
    cluster.start(received.append)
    try:
        deadline = time.time() + 5
        while time.time() < deadline and not any(e["type"] == "task-succeeded" for e in received):
            time.sleep(0.05)
    finally:
        cluster.stop()
    types = {e["type"] for e in received}
    assert {"worker-online", "task-sent", "task-received", "task-succeeded"} <= types
    assert set(cluster.lengths()) == {"celery", "reports"}


def test_background_loop_broadcasts_over_websocket():
    """Full app with the synthetic cluster and real background loops."""
    from fastapi.testclient import TestClient

    monitor = build_monitor(Settings(source="synthetic", tick_seconds=0.2, inspect_seconds=0.5))
    with TestClient(create_app(monitor)) as client, client.websocket_connect("/ws") as ws:
        assert ws.receive_json()["type"] == "snapshot"  # on connect
        pushed = ws.receive_json()  # from the tick loop
        assert pushed["type"] == "snapshot"
        assert set(pushed["data"]["queues"]) >= {"celery"}
        assert client.get("/api/health").json()["counters"]["ticks"] >= 1


def test_hub_drops_dead_clients():
    class Dead:
        async def send_text(self, text):
            raise RuntimeError("closed")

    class Alive:
        def __init__(self):
            self.messages = []

        async def send_text(self, text):
            self.messages.append(text)

    hub, dead, alive = Hub(), Dead(), Alive()
    hub.add(dead)
    hub.add(alive)
    asyncio.run(hub.broadcast({"type": "ping"}))
    assert len(hub) == 1
    assert alive.messages == ['{"type": "ping"}']
