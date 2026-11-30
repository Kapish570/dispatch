"""HTTP-маршрути частини Web: заявки, довга операція, функції персоналу (контракт — openapi/web.yaml)."""

from typing import Annotated, Any, Literal

from fastapi import APIRouter, Header, Query, Request, Response
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field

from ..domain.errors import ForbiddenFields
from ..infra import config
from ..services import help_requests
from .web_deps import User

router = APIRouter(prefix="/v1")

Kind = Literal["medicine", "escort", "food", "other"]
OWNER_FIELDS = {"user_id", "status", "version", "team_id", "channel", "id", "created_at", "accept_deadline"}


class RequestCreate(BaseModel):
    """Тіло головної операції. Невідомі поля відхиляються (422)."""

    model_config = ConfigDict(extra="forbid")

    district_id: str = Field(min_length=1, max_length=64)
    address: str = Field(min_length=3, max_length=300)
    kind: Kind
    kits: int = Field(default=0, ge=0, le=20, description="кількість наборів допомоги")
    priority: int | None = Field(default=None, ge=1, le=3, description="ЛР6: 1 — терміново; немає — 2")


def _replay_or(result: help_requests.Result, response: Response) -> Any:
    if result.replayed:
        return JSONResponse(
            result.body, status_code=result.status, headers={**result.headers, "Idempotent-Replayed": "true"}
        )
    response.status_code = result.status
    response.headers.update(result.headers)
    return result.body


@router.post("/requests", status_code=201)
async def create_request(
    body: RequestCreate, user: User, response: Response, idempotency_key: Annotated[str | None, Header()] = None
) -> Any:
    """Головна операція О1.4: подати заявку й одразу призначити вільну команду району."""
    data = body.model_dump()
    if not config.PRIORITY_ENABLED:
        if data.pop("priority") is not None:  # попередня версія не знає поля priority
            raise ForbiddenFields("Поле priority не підтримується цією версією")
    elif data["priority"] is None:
        data["priority"] = 2  # клієнт попередньої версії: звичайний пріоритет
    return _replay_or(await help_requests.create(user, data, idempotency_key), response)


@router.get("/requests")
async def list_requests(
    user: User, limit: Annotated[int, Query(ge=1, le=50)] = 20, cursor: str | None = None
) -> dict[str, Any]:
    """Власні заявки від найновіших; курсор за парою (created_at, id) (О1.5)."""
    items, next_cursor = await help_requests.list_page(user, limit, cursor)
    return {"items": items, "next_cursor": next_cursor}


@router.get("/requests/{request_id}")
async def get_request(request_id: str, user: User, response: Response) -> dict[str, Any]:
    """Чужа й відсутня заявка — однаковий 404."""
    body, etag = await help_requests.get_one(user, request_id)
    response.headers["ETag"] = etag
    return body


@router.patch("/requests/{request_id}")
async def change_request(
    request_id: str,
    request: Request,
    user: User,
    response: Response,
    if_match: Annotated[str | None, Header()] = None,
) -> dict[str, Any]:
    """Змінити адресу з If-Match. Поля власника, стану й версії змінювати не можна — 422 (О3.2)."""
    body = await request.json()
    if not isinstance(body, dict):
        raise ForbiddenFields("Тіло — об'єкт JSON з полем address")
    forbidden = sorted(set(body) & OWNER_FIELDS)
    unknown = sorted(set(body) - OWNER_FIELDS - {"address"})
    if forbidden or unknown or "address" not in body:
        raise ForbiddenFields(f"Змінювати можна лише address; заборонені поля: {forbidden + unknown}")
    address = body["address"]
    if not isinstance(address, str) or not 3 <= len(address) <= 300:
        raise ForbiddenFields("address — рядок 3–300 символів")
    view, etag = await help_requests.change_address(user, request_id, address, if_match)
    response.headers["ETag"] = etag
    return view


@router.post("/requests/{request_id}/cancel")
async def cancel_request(request_id: str, user: User) -> dict[str, Any]:
    return await help_requests.cancel(user, request_id)


@router.post("/requests/{request_id}/dispatches", status_code=202)
async def dispatch_request(
    request_id: str, user: User, response: Response, idempotency_key: Annotated[str | None, Header()] = None
) -> Any:
    """Передати команді — довга операція (О4.1): 202, Location: /v1/operations/{op}, Retry-After."""
    return _replay_or(await help_requests.dispatch(user, request_id, idempotency_key), response)


@router.get("/operations/{op_id}")
async def get_operation(op_id: str, user: User, response: Response) -> dict[str, Any]:
    body, headers = await help_requests.get_operation(user, op_id)
    response.headers.update(headers)
    return body


# ---------- функції персоналу (роль staff) ----------
@router.post("/teams/{team_id}/off")
async def team_off(team_id: str, user: User) -> dict[str, Any]:
    return await help_requests.team_off(user, team_id)


@router.get("/staff/queue")
async def staff_queue(user: User, limit: Annotated[int, Query(ge=1, le=100)] = 50) -> dict[str, Any]:
    return {"items": await help_requests.staff_queue(user, limit)}


@router.post("/requests/{request_id}/done")
async def complete_request(request_id: str, user: User) -> dict[str, Any]:
    return await help_requests.complete(user, request_id)
