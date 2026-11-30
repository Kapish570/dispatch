"""Маршрути координації (DPC ЛР6): власник і покоління, реєстрація покоління, захищений запис, історія."""

from typing import Annotated, Any, Literal

from fastapi import APIRouter, Depends, Query
from pydantic import BaseModel, ConfigDict, Field

from ..infra import auth
from ..services import coordination

router = APIRouter(prefix="/v1", dependencies=[Depends(auth.require_token)])


class Generation(BaseModel):
    model_config = ConfigDict(extra="forbid")

    owner: str = Field(min_length=1, max_length=64)
    generation: int = Field(ge=1)


class DispatcherWrite(BaseModel):
    model_config = ConfigDict(extra="forbid")

    owner: str
    generation: int | None = None
    action: Literal["assign", "release"]
    district: str
    task_id: str = Field(min_length=1, max_length=80)
    team_id: str | None = None


@router.get("/coordinator")
async def coordinator() -> dict[str, Any]:
    return await coordination.coordinator_state()


@router.post("/coordinator/generations", status_code=201)
async def register(body: Generation) -> dict[str, Any]:
    return await coordination.register(body.owner, body.generation)


@router.get("/dispatcher/view")
async def dispatcher_view(district: str = "coord") -> dict[str, Any]:
    return await coordination.view(district)


@router.post("/dispatcher/writes")
async def dispatcher_write(body: DispatcherWrite) -> dict[str, Any]:
    return await coordination.write(body.owner, body.generation, body.action, body.district, body.task_id, body.team_id)


@router.get("/history")
async def history(limit: Annotated[int, Query(ge=1, le=1000)] = 200, district: str = "coord") -> dict[str, Any]:
    return await coordination.history(limit, district)


@router.get("/history/check")
async def history_check(district: str = "coord") -> dict[str, Any]:
    """Одна команда перевірки (О6.3): інваріант «команда — одне завдання» і відсутність прийнятих записів
    старого покоління після реєстрації нового."""
    return (await coordination.history(1, district))["check"]
