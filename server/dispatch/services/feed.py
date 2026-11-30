"""Стрічка сповіщень (Web О5.3): GET /v1/me/notifications?after= і GET /v1/me/notifications/head."""

from typing import Any

from ..infra import db
from ..repositories import notifications as notifications_repo


def item(row: dict[str, Any]) -> dict[str, Any]:
    return {
        "position": row["position"],
        "kind": row["type"],
        "payload": row["payload"],
        "created_at": row["created_at"].isoformat(),
    }


async def page(user: dict[str, Any], after: int, limit: int) -> dict[str, Any]:
    async with db.connection() as conn:
        rows = await notifications_repo.after(conn, user["id"], after, limit)
    items = [item(r) for r in rows]
    return {"items": items, "next_after": items[-1]["position"] if items else after}


async def head(user: dict[str, Any]) -> dict[str, int]:
    async with db.connection() as conn:
        return {"position": await notifications_repo.head(conn, user["id"])}
