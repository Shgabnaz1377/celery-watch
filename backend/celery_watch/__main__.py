"""Entry point: ``python -m celery_watch`` (or the ``celery-watch`` script)."""

from __future__ import annotations

import logging
import os

from fastapi import FastAPI

from .alerts import WebhookNotifier, load_config
from .app import create_app
from .config import Settings
from .monitor import Monitor
from .storage import HistoryStore

log = logging.getLogger("celery_watch")


def build_monitor(settings: Settings) -> Monitor:
    rules, webhook_from_file = [], None
    if settings.alerts_file:
        rules, webhook_from_file = load_config(settings.alerts_file)
        log.info("loaded %d alert rule(s) from %s", len(rules), settings.alerts_file)

    webhook_url = settings.webhook_url or webhook_from_file
    notifier = WebhookNotifier(webhook_url) if webhook_url else None
    store = HistoryStore(settings.sqlite_path) if settings.sqlite_path else None

    if settings.source == "synthetic":
        from .synthetic import SyntheticCluster

        cluster = SyntheticCluster()
        return Monitor(
            settings,
            source=cluster,
            queue_probe=cluster,
            inspector=cluster,
            controller=cluster,
            rules=rules,
            notifier=notifier,
            store=store,
        )

    from .celery_backend import (
        CeleryController,
        CeleryEventSource,
        CeleryInspector,
        RedisQueueProbe,
        make_celery_app,
    )

    if not settings.broker_url.startswith(("redis://", "rediss://")):
        raise SystemExit(
            "celery-watch reads queue depths from Redis: CW_BROKER_URL must be redis://"
        )
    app = make_celery_app(settings.broker_url)
    return Monitor(
        settings,
        source=CeleryEventSource(app),
        queue_probe=RedisQueueProbe(settings.broker_url, settings.queues),
        inspector=CeleryInspector(app),
        controller=CeleryController(app),
        rules=rules,
        notifier=notifier,
        store=store,
    )


def create() -> FastAPI:
    """App factory for ``uvicorn --factory celery_watch.__main__:create``."""
    logging.basicConfig(
        level=os.environ.get("CW_LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    return create_app(build_monitor(Settings.from_env()))


def main() -> None:
    import uvicorn

    settings = Settings.from_env()
    uvicorn.run(
        "celery_watch.__main__:create", factory=True, host=settings.host, port=settings.port
    )


if __name__ == "__main__":
    main()
