"""Користувачі (таблиця app_user)."""

from typing import Any

from psycopg import AsyncConnection


async def get(conn: AsyncConnection, user_id: str) -> dict[str, Any] | None:
    cur = await conn.execute("SELECT id, login, name, role FROM app_user WHERE id = %s", (user_id,))
    return await cur.fetchone()


async def by_login(conn: AsyncConnection, login: str) -> dict[str, Any] | None:
    cur = await conn.execute("SELECT id, login, name, role, password_hash FROM app_user WHERE login = %s", (login,))
    return await cur.fetchone()


async def next_notification_position(conn: AsyncConnection, user_id: str) -> int:
    """Наступна позиція стрічки. Рядок користувача блокується до кінця транзакції: транзакції одного
    користувача фіксуються в порядку позицій, тож прогалин, що заповнюються пізніше, немає (О5.3)."""
    cur = await conn.execute(
        "UPDATE app_user SET notification_seq = notification_seq + 1 WHERE id = %s RETURNING notification_seq",
        (user_id,),
    )
    return (await cur.fetchone())["notification_seq"]
