"""Сесії входу й квитки WebSocket (таблиці session, ws_ticket)."""

from typing import Any

from psycopg import AsyncConnection


async def create(conn: AsyncConnection, session_id: str, token_hash: str, user_id: str, ttl_s: int) -> dict:
    cur = await conn.execute(
        """INSERT INTO user_session (id, token_hash, user_id, expires_at)
           VALUES (%s, %s, %s, now() + make_interval(secs => %s)) RETURNING id, expires_at""",
        (session_id, token_hash, user_id, ttl_s),
    )
    return await cur.fetchone()


async def user_by_token(conn: AsyncConnection, token_hash: str) -> dict[str, Any] | None:
    """Користувач чинної сесії; прострочена сесія не діє."""
    cur = await conn.execute(
        """SELECT u.id, u.login, u.name, u.role, s.id AS session_id, s.expires_at
             FROM user_session s JOIN app_user u ON u.id = s.user_id
            WHERE s.token_hash = %s AND s.expires_at > now()""",
        (token_hash,),
    )
    return await cur.fetchone()


async def delete(conn: AsyncConnection, session_id: str) -> None:
    await conn.execute("DELETE FROM user_session WHERE id = %s", (session_id,))


async def create_ticket(conn: AsyncConnection, ticket_hash: str, user_id: str, session_id: str, ttl_s: int) -> None:
    await conn.execute(
        """INSERT INTO ws_ticket (ticket_hash, user_id, session_id, expires_at)
           VALUES (%s, %s, %s, now() + make_interval(secs => %s))""",
        (ticket_hash, user_id, session_id, ttl_s),
    )


async def use_ticket(conn: AsyncConnection, ticket_hash: str) -> dict[str, Any] | None:
    """Одна інструкція: квиток позначається використаним, лише якщо він чинний і ще не використаний,
    а його сесія існує. Другий виклик з тим самим квитком нічого не поверне."""
    cur = await conn.execute(
        """UPDATE ws_ticket t SET used_at = now()
             FROM user_session s
            WHERE t.ticket_hash = %s AND t.used_at IS NULL AND t.expires_at > now()
              AND s.id = t.session_id AND s.expires_at > now()
        RETURNING t.user_id, t.session_id""",
        (ticket_hash,),
    )
    return await cur.fetchone()
