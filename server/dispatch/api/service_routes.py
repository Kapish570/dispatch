"""Службові маршрути: /health, /ready, /metrics. Однакові для обох частин (контракти — openapi/)."""

from fastapi import APIRouter
from fastapi.responses import JSONResponse, PlainTextResponse

from ..infra import config, db, lifecycle, metrics


def web_router() -> APIRouter:
    router = APIRouter()

    @router.get("/health")
    async def health() -> dict[str, str]:
        """Життєздатність: процес відповідає, без звернення до бази (швидко й під навантаженням)."""
        return {"status": "ok", "instance": config.INSTANCE}

    @router.get("/ready")
    async def ready() -> JSONResponse:
        """Готовність: екземпляр бачить базу й не завершує роботу (О6.3: після SIGTERM — 503)."""
        if lifecycle.is_draining():
            return JSONResponse({"status": "draining"}, status_code=503, headers={"Retry-After": "1"})
        if not await db.ping():
            return JSONResponse({"status": "database unavailable"}, status_code=503, headers={"Retry-After": "1"})
        return JSONResponse({"status": "ready", "instance": config.INSTANCE})

    @router.get("/metrics", include_in_schema=False)
    async def prometheus() -> PlainTextResponse:
        return PlainTextResponse(metrics.prometheus(), media_type="text/plain; version=0.0.4")

    return router


def dpc_router() -> APIRouter:
    router = APIRouter()

    @router.get("/health")
    async def health() -> dict[str, str]:
        return {"status": "ok", "instance": config.INSTANCE}

    @router.get("/ready")
    async def ready() -> JSONResponse:
        if lifecycle.is_draining():
            return JSONResponse({"status": "draining"}, status_code=503, headers={"Retry-After": "1"})
        return JSONResponse({"status": "ready", "instance": config.INSTANCE})

    @router.get("/metrics")
    async def snapshot() -> dict[str, object]:
        return metrics.snapshot()

    @router.get("/metrics/prom")
    async def prometheus() -> PlainTextResponse:
        return PlainTextResponse(metrics.prometheus(), media_type="text/plain; version=0.0.4")

    return router
