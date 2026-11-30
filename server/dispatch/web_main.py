"""Процес Web (app-a, app-b): `uvicorn dispatch.web_main:app --host 0.0.0.0 --port 8000`."""

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from .api import errors, service_routes, web_auth, web_requests
from .infra import config, db, lifecycle, middleware, problems
from .infra.jsonlog import log
from .services import idempotency


@asynccontextmanager
async def lifespan(_: FastAPI) -> AsyncIterator[None]:
    await db.open_pool()
    purge = asyncio.create_task(idempotency.purge_loop())  # О2.2: прибирання прострочених ключів
    lifecycle.install_sigterm()  # О6.3: SIGTERM → /ready 503 → дочекатися розпочатих запитів
    log("web.started", priority_enabled=config.PRIORITY_ENABLED)
    yield
    purge.cancel()
    await db.close_pool()
    log("web.stopped")


# Контракт — openapi/web.yaml, тому згенеровані маршрути схеми вимкнено.
app = FastAPI(lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)
# Клієнт працює на іншому походженні: дозволено лише CLIENT_ORIGIN, без "*" (О3.3).
app.add_middleware(
    CORSMiddleware,
    allow_origins=[config.CLIENT_ORIGIN],
    allow_methods=["GET", "POST", "PATCH"],
    allow_headers=["Content-Type", "Authorization", "Idempotency-Key", "If-Match", "X-Request-ID"],
    expose_headers=["Location", "ETag", "Retry-After", "X-Request-ID", "X-Instance", "Idempotent-Replayed"],
)
middleware.install(app)  # після CORS — зовнішній: X-Request-ID має й відповідь на OPTIONS
problems.install(app, split_validation=True)
errors.install(app)
app.include_router(service_routes.web_router())
app.include_router(web_auth.router)
app.include_router(web_requests.router)
