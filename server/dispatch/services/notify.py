"""Сповіщення користувача: запис у стрічку й вихідна подія для шлюзів — в одній транзакції з ефектом.

Позицію видає лічильник користувача (repositories/users.next_notification_position). Шлюзи отримують
подію з теми notifications (О5.2), клієнт дочитує пропущене з GET /v1/me/notifications (О5.3).
"""

from datetime import UTC, datetime
from typing import Any

from psycopg import AsyncConnection

from ..repositories import notifications as notifications_repo
from ..repositories import outbox
from ..repositories import users as users_repo


async def notify(conn: AsyncConnection, user_id: str | None, event_id: str, type_: str, data: dict[str, Any]) -> None:
    """event_id — стабільний ідентифікатор сповіщення: повтор не створює дубля в стрічці."""
    if user_id is None:  # заявка гарячої лінії не має користувача сайту
        return
    position = await users_repo.next_notification_position(conn, user_id)
    row = await notifications_repo.insert(conn, user_id, position, event_id, type_, data)
    if row is None:
        return
    await outbox.add(
        conn,
        outbox.NOTIFICATIONS,
        user_id,
        "notification",
        {
            "kind": "notification",
            "user_id": user_id,
            "position": position,
            "type": type_,
            "data": data,
            "created_at": row["created_at"].isoformat(),
        },
    )


async def team_status(conn: AsyncConnection, request: dict[str, Any], status: str, at: datetime) -> None:
    """Подія потоку team-status для частини DPC (ЛР5): accepted — заявка в роботі, done — ні."""
    await outbox.add(
        conn,
        outbox.TEAM_STATUS,
        request["district_id"],
        f"team.{status}",
        {
            "event_id": f"{request['id']}:{status}",
            "request_id": request["id"],
            "team_id": request["team_id"],
            "district": request["district_id"],
            "status": status,
            "event_time": at.astimezone(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
        },
    )
