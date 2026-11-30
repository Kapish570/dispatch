"""X-Request-ID, один рядок JSON-журналу на запит і метрики запитів.

X-Request-ID береться із запиту, якщо виглядає прийнятно, інакше створюється новий; повертається
у відповіді. X-Instance показує клієнту, який екземпляр відповів. У журналі — ШАБЛОН маршруту
(/v1/requests/{request_id}), а не шлях з ідентифікаторами.
"""

import re
import time
import uuid

from fastapi import FastAPI, Request, Response
from starlette.middleware.base import RequestResponseEndpoint

from . import config, metrics, problems
from .jsonlog import log

_SANE_ID = re.compile(r"^[A-Za-z0-9._:-]{1,128}$")


def _route_template(request: Request) -> str:
    return getattr(request.scope.get("route"), "path", "unmatched")


async def observe(request: Request, call_next: RequestResponseEndpoint) -> Response:
    incoming = request.headers.get("x-request-id", "")
    request_id = incoming if _SANE_ID.match(incoming) else str(uuid.uuid4())
    request.state.request_id = request_id

    started = time.perf_counter()
    metrics.request_started()
    status = 500
    try:
        try:
            response = await call_next(request)
        except Exception as exc:  # noqa: BLE001 - відповідь будується тут, тож вона отримає заголовки нижче
            response = problems.crash(request, exc)
        status = response.status_code
    finally:
        elapsed = time.perf_counter() - started
        route = _route_template(request)
        metrics.request_finished(request.method, route, status, elapsed)
        log(
            "http.request",
            request_id=request_id,
            method=request.method,
            route=route,
            status=status,
            duration_ms=round(elapsed * 1000, 1),
        )

    response.headers["X-Request-ID"] = request_id
    response.headers["X-Instance"] = config.INSTANCE
    response.headers["Server-Timing"] = f"app;dur={elapsed * 1000:.1f}"
    return response


def install(app: FastAPI) -> None:
    app.middleware("http")(observe)
