"""Відображення помилок предметної області на HTTP-статуси (Problem Details)."""

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from ..domain import errors as e
from ..infra.problems import Problem

STATUS: dict[type[e.DomainError], int] = {
    e.UserRequired: 401,
    e.NotFound: 404,
    e.DistrictNotFound: 404,
    e.NoFreeTeam: 409,
    e.DuplicateRequest: 409,
    e.IdempotencyKeyInProgress: 409,
    e.BadCursor: 400,
    e.IdempotencyKeyRequired: 400,
    e.IdempotencyKeyInvalid: 400,
    e.IdempotencyKeyReused: 422,
    e.QueueFull: 429,
    e.ComputeFailed: 500,
    e.BadCredentials: 401,
    e.Forbidden: 403,
    e.ForbiddenFields: 422,
    e.PreconditionRequired: 428,
    e.PreconditionFailed: 412,
    e.WrongState: 409,
    e.TicketInvalid: 401,
    e.CursorGone: 410,
    e.StaleGeneration: 409,
    e.ReportNotReady: 404,
    e.ServiceDraining: 503,
}
RETRY_AFTER = {e.QueueFull, e.IdempotencyKeyInProgress, e.ServiceDraining}


def install(app: FastAPI) -> None:
    @app.exception_handler(e.DomainError)
    async def on_domain_error(request: Request, exc: e.DomainError) -> JSONResponse:
        headers = {"Retry-After": "1"} if type(exc) in RETRY_AFTER else None
        extra = {"WWW-Authenticate": "Bearer"} if isinstance(exc, e.UserRequired | e.BadCredentials) else None
        problem = Problem(
            STATUS[type(exc)], exc.slug, exc.title, exc.detail, headers={**(headers or {}), **(extra or {})}
        )
        return problem.response(request.url.path)
