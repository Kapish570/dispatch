"""Вхід, вихід, поточна особа, квиток WebSocket і стрічка сповіщень (Web ЛР3, ЛР5)."""

from typing import Annotated, Any

from fastapi import APIRouter, Query, Response
from pydantic import BaseModel, ConfigDict, Field

from ..services import auth, feed
from .web_deps import User

router = APIRouter(prefix="/v1")


class Login(BaseModel):
    model_config = ConfigDict(extra="forbid")

    login: str = Field(min_length=1, max_length=64)
    password: str = Field(min_length=1, max_length=128)


@router.post("/auth/login")
async def login(body: Login) -> dict[str, Any]:
    return await auth.login(body.login, body.password)


@router.post("/auth/logout", status_code=204)
async def logout(user: User) -> Response:
    await auth.logout(user)
    return Response(status_code=204)


@router.get("/me")
async def me(user: User) -> dict[str, Any]:
    return {
        "id": user["id"],
        "login": user["login"],
        "name": user["name"],
        "role": user["role"],
        "session_expires_at": user["expires_at"].isoformat(),
    }


@router.post("/ws-tickets", status_code=201)
async def ws_ticket(user: User) -> dict[str, Any]:
    return await auth.ws_ticket(user)


@router.get("/me/notifications")
async def notifications(
    user: User, after: Annotated[int, Query(ge=0)] = 0, limit: Annotated[int, Query(ge=1, le=100)] = 50
) -> dict[str, Any]:
    return await feed.page(user, after, limit)


@router.get("/me/notifications/head")
async def notifications_head(user: User) -> dict[str, int]:
    return await feed.head(user)
