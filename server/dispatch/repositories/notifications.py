"""Стрічка сповіщень користувача (таблиця notification, Web О4.3, О5.3)."""

from typing import Any

from psycopg import AsyncConnection
from psycopg.types.json import Jsonb


async def insert(
    conn: AsyncConnection, user_id: str, position: int, event_id: str, type_: str, payload: dict[str, Any]
) -> dict[str, Any] | None:
    cur = await conn.execute(
        """INSERT INTO notification (user_id, position, event_id, type, payload) VALUES (%s, %s, %s, %s, %s)
           ON CONFLICT (event_id) DO NOTHING RETURNING user_id, position, type, payload, created_at""",
        (user_id, position, event_id, type_, Jsonb(payload)),
    )
    return await cur.fetchone()


async def after(conn: AsyncConnection, user_id: str, position: int, limit: int) -> list[dict[str, Any]]:
    cur = await conn.execute(
        """SELECT position, type, payload, created_at FROM notification
            WHERE user_id = %s AND position > %s ORDER BY position LIMIT %s""",
        (user_id, position, limit),
    )
    return await cur.fetchall()


async def head(conn: AsyncConnection, user_id: str) -> int:
    """Межа стрічки — найбільша ЗАФІКСОВАНА позиція. Позиції одного користувача фіксуються по черзі
    (рядок app_user заблоковано до кінця транзакції), тож нижче межі прогалин немає."""
    cur = await conn.execute(
        "SELECT coalesce(max(position), 0) AS head FROM notification WHERE user_id = %s", (user_id,)
    )
    return (await cur.fetchone())["head"]
