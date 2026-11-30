"""HTTP-маршрути частини DPC: черга гарячої лінії (контракт — openapi/dpc.yaml)."""

from typing import Any, Literal

from fastapi import APIRouter, Depends, Response
from pydantic import BaseModel, ConfigDict, Field

from ..infra import auth
from ..services import effects
from ..services.assignment_queue import assignment_queue

router = APIRouter(prefix="/v1", dependencies=[Depends(auth.require_token)])


class AssignmentCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    request_id: str = Field(min_length=1, max_length=64, pattern=r"^[A-Za-z0-9._:-]+$")
    district: str = Field(min_length=1, max_length=64)
    kind: Literal["medicine", "escort", "food", "other"]
    address: str = Field(default="дзвінок на гарячу лінію", min_length=3, max_length=300)
    priority: int = Field(default=2, ge=1, le=3, description="ЛР6: 1 — терміново")


@router.post("/assignment-requests", status_code=202)
async def accept(body: AssignmentCreate, response: Response) -> dict[str, Any]:
    """Приймання в обмежену чергу; повна черга — 429 з Retry-After (О1.1, О1.2)."""
    await assignment_queue.accept(body.request_id, body.district, body.kind, body.address, body.priority)
    response.headers["Location"] = f"/v1/assignment-requests/{body.request_id}"
    return {"id": body.request_id, "state": "queued", "reason": None}


@router.get("/assignment-requests/{request_id}")
async def get_state(request_id: str) -> dict[str, Any]:
    return await assignment_queue.get_state(request_id)


@router.get("/district-teams/{district}")
async def resource_state(district: str) -> dict[str, Any]:
    """Стан ресурсу й перевірка інваріанта «команда виконує одну заявку» (О1.4)."""
    return await assignment_queue.resource_state(district)


class Effect(BaseModel):
    request_id: str
    district: str
    kind: str
    address: str


internal = APIRouter(prefix="/internal", dependencies=[Depends(auth.require_token)], include_in_schema=False)


@internal.post("/effects")
async def receive_effect(body: Effect) -> dict[str, Any]:
    """Приймач ефектів задач Ray (О3.3); викликають лише виконавці Ray (той самий токен API)."""
    return await effects.receive(body.model_dump())
