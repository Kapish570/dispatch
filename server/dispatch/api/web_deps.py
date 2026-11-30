"""Залежність «поточний користувач» для маршрутів Web (О3.1)."""

from typing import Annotated, Any

from fastapi import Depends, Header

from ..services import auth


async def current_user(authorization: Annotated[str | None, Header()] = None) -> dict[str, Any]:
    return await auth.authenticate(authorization)


User = Annotated[dict[str, Any], Depends(current_user)]
