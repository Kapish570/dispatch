"""Процес DPC (api): `uvicorn dispatch.dpc_main:app --host 0.0.0.0 --port 8000`."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from .api import dpc_analytics, dpc_assignments, dpc_compute, dpc_coordination, errors, service_routes
from .infra import config, db, lifecycle, middleware, problems
from .infra.jsonlog import log
from .services.assignment_queue import assignment_queue


@asynccontextmanager
async def lifespan(_: FastAPI) -> AsyncIterator[None]:
    await db.open_pool()
    if config.EXECUTION == "ray":  # ЛР3: клієнт кластера Ray (той самий образ і версія Ray)
        import ray

        ray.init(address=config.RAY_ADDRESS, log_to_driver=False)
    assignment_queue.start()  # О1.2, О1.3: обмежена черга й пул обробників
    # Д1.4: SIGTERM → нові запити 503, прийняті обробляються до кінця, потім процес завершується
    lifecycle.install_sigterm(on_drain=assignment_queue.drain)
    log("dpc.started", execution=config.EXECUTION, fencing=config.FENCING)
    yield
    await assignment_queue.drain()
    await assignment_queue.stop()
    await db.close_pool()
    log("dpc.stopped")


app = FastAPI(lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)
middleware.install(app)
problems.install(app, split_validation=False)
errors.install(app)
app.include_router(service_routes.dpc_router())
app.include_router(dpc_assignments.router)
app.include_router(dpc_assignments.internal)
app.include_router(dpc_compute.router)
app.include_router(dpc_analytics.router)
app.include_router(dpc_coordination.router)
