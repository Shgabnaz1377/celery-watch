"""FastAPI application: REST endpoints, the live WebSocket and the background loops."""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Literal

from fastapi import FastAPI, HTTPException, Query, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel

from . import __version__
from .monitor import ActionRejected, Monitor, TaskNotFound

log = logging.getLogger(__name__)


class Hub:
    """Fan-out of JSON messages to connected WebSocket clients."""

    def __init__(self) -> None:
        self._clients: set[WebSocket] = set()

    def __len__(self) -> int:
        return len(self._clients)

    def add(self, ws: WebSocket) -> None:
        self._clients.add(ws)

    def discard(self, ws: WebSocket) -> None:
        self._clients.discard(ws)

    async def broadcast(self, message: dict) -> None:
        if not self._clients:
            return
        text = json.dumps(message)
        for ws in list(self._clients):
            try:
                await ws.send_text(text)
            except Exception:  # a dead socket must not affect the others
                self._clients.discard(ws)


class RevokeRequest(BaseModel):
    terminate: bool = False
    signal: Literal["SIGTERM", "SIGKILL", "SIGINT", "SIGQUIT"] = "SIGTERM"


async def tick_loop(monitor: Monitor, hub: Hub) -> None:
    pending: set[asyncio.Task] = set()
    interval = monitor.settings.tick_seconds
    loop = asyncio.get_running_loop()
    while True:
        started = loop.time()
        try:
            transitions = await asyncio.to_thread(monitor.tick)
            for transition in transitions:
                task = asyncio.create_task(monitor.notify(transition))
                pending.add(task)
                task.add_done_callback(pending.discard)
            await hub.broadcast({"type": "snapshot", "data": monitor.snapshot()})
        except Exception:
            log.exception("tick failed")
        await asyncio.sleep(max(0.0, interval - (loop.time() - started)))


async def inspect_loop(monitor: Monitor) -> None:
    while True:
        await asyncio.to_thread(monitor.poll_inspect)
        await asyncio.sleep(monitor.settings.inspect_seconds)


def create_app(monitor: Monitor, *, start_background: bool = True) -> FastAPI:
    hub = Hub()

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        tasks: list[asyncio.Task] = []
        if start_background:
            monitor.start_source()
            tasks.append(asyncio.create_task(tick_loop(monitor, hub)))
            if monitor.inspector is not None:
                tasks.append(asyncio.create_task(inspect_loop(monitor)))
        try:
            yield
        finally:
            for task in tasks:
                task.cancel()
            for task in tasks:
                with contextlib.suppress(asyncio.CancelledError):
                    await task
            if start_background:
                await asyncio.to_thread(monitor.stop_source)
            monitor.close()

    app = FastAPI(title="celery-watch", version=__version__, lifespan=lifespan)
    app.state.monitor = monitor
    app.state.hub = hub

    if monitor.settings.cors_origins:
        app.add_middleware(
            CORSMiddleware,
            allow_origins=list(monitor.settings.cors_origins),
            allow_methods=["GET", "POST"],
            allow_headers=["*"],
        )

    @app.get("/api/health")
    def health() -> dict:
        return {"version": __version__, **monitor.health()}

    @app.get("/api/overview")
    def overview() -> dict:
        return monitor.snapshot()

    @app.get("/api/workers")
    def workers() -> list[dict]:
        return monitor.workers()

    @app.get("/api/queues")
    def queues() -> dict[str, int]:
        return monitor.queues()

    @app.get("/api/queues/history")
    def queue_history(
        seconds: float = Query(900, gt=0, le=30 * 86400),
        bucket: float | None = Query(None, gt=0),
    ) -> list[dict]:
        return monitor.queue_series(seconds, bucket)

    @app.get("/api/metrics")
    def metrics(window: float | None = Query(None, gt=0)) -> dict:
        if window is not None and window > monitor.metrics.retention_seconds:
            raise HTTPException(
                422, f"window exceeds retention of {monitor.metrics.retention_seconds:g}s"
            )
        return monitor.metrics_summary(window)

    @app.get("/api/tasks/failed")
    def failed_tasks(limit: int = Query(50, ge=1, le=500)) -> list[dict]:
        return monitor.failures(limit)

    @app.get("/api/tasks/{task_id}")
    def task(task_id: str) -> dict:
        try:
            return monitor.task(task_id)
        except TaskNotFound:
            raise HTTPException(404, "task not found") from None

    @app.post("/api/tasks/{task_id}/retry", status_code=202)
    def retry(task_id: str) -> dict:
        try:
            new_id = monitor.retry_task(task_id)
        except TaskNotFound:
            raise HTTPException(404, "task not found") from None
        except ActionRejected as exc:
            raise HTTPException(409, str(exc)) from None
        return {"task_id": task_id, "new_task_id": new_id}

    @app.post("/api/tasks/{task_id}/revoke", status_code=202)
    def revoke(task_id: str, body: RevokeRequest | None = None) -> dict:
        body = body or RevokeRequest()
        try:
            monitor.revoke_task(task_id, body.terminate, body.signal)
        except TaskNotFound:
            raise HTTPException(404, "task not found") from None
        except ActionRejected as exc:
            raise HTTPException(409, str(exc)) from None
        return {"task_id": task_id, "revoked": True, "terminate": body.terminate}

    @app.get("/api/alerts")
    def alerts() -> dict:
        return monitor.alert_status()

    @app.websocket("/ws")
    async def live(ws: WebSocket) -> None:
        await ws.accept()
        hub.add(ws)
        try:
            await ws.send_json({"type": "snapshot", "data": monitor.snapshot()})
            while True:
                message = await ws.receive_text()
                if message == "refresh":
                    await ws.send_json({"type": "snapshot", "data": monitor.snapshot()})
        except WebSocketDisconnect:
            pass
        finally:
            hub.discard(ws)

    return app
