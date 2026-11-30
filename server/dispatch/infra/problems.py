"""Помилки як Problem Details (RFC 9457): application/problem+json з type, title, status, detail."""

from typing import Any

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException

from . import config
from .jsonlog import log

MEDIA_TYPE = "application/problem+json"


class Problem(Exception):
    def __init__(
        self,
        status: int,
        slug: str,
        title: str,
        detail: str | None = None,
        headers: dict[str, str] | None = None,
        **extra: Any,
    ) -> None:
        super().__init__(title)
        self.status = status
        self.slug = slug
        self.title = title
        self.detail = detail
        self.headers = headers or {}
        self.extra = extra

    def response(self, instance: str) -> JSONResponse:
        body: dict[str, Any] = {"type": config.PROBLEM_BASE + self.slug, "title": self.title, "status": self.status}
        if self.detail:
            body["detail"] = self.detail
        body["instance"] = instance
        body.update(self.extra)
        return JSONResponse(body, status_code=self.status, headers=self.headers, media_type=MEDIA_TYPE)


def install(app: FastAPI, *, split_validation: bool) -> None:
    """split_validation: Web розрізняє «не JSON» (400) і «неправильні поля» (422); DPC дає 400 на все."""

    @app.exception_handler(Problem)
    async def on_problem(request: Request, exc: Problem) -> JSONResponse:
        return exc.response(request.url.path)

    @app.exception_handler(HTTPException)
    async def on_http(request: Request, exc: HTTPException) -> JSONResponse:
        slug = {404: "not-found", 405: "method-not-allowed"}.get(exc.status_code, "http-error")
        return Problem(exc.status_code, slug, str(exc.detail), headers=dict(exc.headers or {})).response(
            request.url.path
        )

    @app.exception_handler(RequestValidationError)
    async def on_invalid(request: Request, exc: RequestValidationError) -> JSONResponse:
        errors = [
            {"field": ".".join(str(p) for p in e.get("loc", ())), "message": e.get("msg", "")} for e in exc.errors()
        ]
        if not split_validation:
            problem = Problem(400, "invalid-request", "Invalid request", errors=errors)
        elif any(e.get("type") == "json_invalid" for e in exc.errors()):
            problem = Problem(400, "malformed-json", "Request body is not valid JSON", errors=errors)
        else:
            problem = Problem(422, "invalid-request", "Invalid request data", errors=errors)
        return problem.response(request.url.path)

    @app.exception_handler(Exception)
    async def on_crash(request: Request, exc: Exception) -> JSONResponse:
        return crash(request, exc)


def crash(request: Request, exc: Exception) -> JSONResponse:
    """500 для непередбаченої помилки. Middleware викликає її сам, щоб відповідь мала X-Request-ID."""
    log("request.crash", error=type(exc).__name__)  # лише тип: повідомлення можуть містити дані
    return Problem(500, "internal-error", "Internal server error").response(request.url.path)
