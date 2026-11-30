"""Шлюз WebSocket (Web ЛР5), gateway-a і gateway-b: `uvicorn dispatch.gateway_main:app --port 8000`.

Основа — каркас Web (server/app/gateway.py): процес, читач брокера, маршрут /v1/ws.
"""

import asyncio
import contextlib
import json
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI, WebSocket, WebSocketDisconnect

from .api import service_routes
from .infra import broker, config, db, lifecycle, metrics, middleware
from .infra.jsonlog import log
from .repositories import outbox
from .services import auth
from .services.gateway_hub import POLICY_VIOLATION, SERVICE_RESTART, Connection, Hub

hub = Hub()


async def _read_forever() -> None:
    """Кожен шлюз — власна група (GROUP_ID = gateway-a / gateway-b): отримує всі сповіщення.
    Нові з'єднання дочитують історію зі стрічки, тому старі повідомлення шлюзу не потрібні (latest)."""

    async def handle(record) -> None:
        await hub.on_message(json.loads(record.value))

    while True:
        try:
            await broker.consume(outbox.NOTIFICATIONS, config.GROUP_ID, handle, offset_reset="latest")
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 — читач переживає перезапуск брокера
            log("gateway.reader_error", error=type(exc).__name__)
            await asyncio.sleep(2)


@asynccontextmanager
async def lifespan(_: FastAPI) -> AsyncIterator[None]:
    await db.open_pool(size=4)
    reader = asyncio.create_task(_read_forever())
    metrics.gauge("ws_connections", hub.count)
    lifecycle.install_sigterm(on_drain=lambda: hub.close_all(SERVICE_RESTART))
    log("gateway.started")
    yield
    reader.cancel()
    with contextlib.suppress(asyncio.CancelledError, Exception):
        await reader
    await hub.close_all(SERVICE_RESTART, pause_s=0)
    await db.close_pool()
    log("gateway.stopped")


app = FastAPI(lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)
middleware.install(app)
app.include_router(service_routes.dpc_router())  # /health, /ready, /metrics


@app.websocket("/v1/ws")
async def notifications(socket: WebSocket, ticket: str | None = None) -> None:
    # О5.1: до accept() — перевірка Origin (лише CLIENT_ORIGIN) і одноразового квитка.
    if socket.headers.get("origin") != config.CLIENT_ORIGIN or lifecycle.is_draining():
        await socket.close(code=POLICY_VIOLATION)
        log("ws.rejected", reason="origin" if not lifecycle.is_draining() else "draining")
        return
    owner = await auth.use_ticket(ticket)
    if owner is None:
        await socket.close(code=POLICY_VIOLATION)
        log("ws.rejected", reason="ticket")
        return

    await socket.accept()
    conn = Connection(socket, owner["user_id"], owner["session_id"])
    hub.add(conn)
    log("ws.opened", user=conn.user_id, session=conn.session_id, connections=hub.count())
    try:
        while True:
            await socket.receive_text()  # клієнт може надсилати ping; дані з клієнта не потрібні
    except WebSocketDisconnect:
        pass
    finally:
        hub.remove(conn)
        log("ws.closed", user=conn.user_id, connections=hub.count())
