"""Таблиця assignment_request: запити гарячої лінії та їхній стан (DPC ЛР1)."""

from datetime import datetime
from typing import Any

from psycopg import AsyncConnection


async def insert_queued(
    conn: AsyncConnection, request_id: str, district: str, kind: str, address: str, mode: str
) -> bool:
    """False — запит із таким id уже прийнято."""
    cur = await conn.execute(
        """INSERT INTO assignment_request (id, district_id, kind, address, state, mode)
           VALUES (%s, %s, %s, %s, 'queued', %s) ON CONFLICT (id) DO NOTHING RETURNING id""",
        (request_id, district, kind, address, mode),
    )
    return await cur.fetchone() is not None


async def set_processing(conn: AsyncConnection, request_id: str) -> None:
    await conn.execute("UPDATE assignment_request SET state = 'processing' WHERE id = %s", (request_id,))


async def finish(conn: AsyncConnection, request_id: str, state: str, reason: str | None) -> None:
    await conn.execute(
        "UPDATE assignment_request SET state = %s, reason = %s, finished_at = now() WHERE id = %s",
        (state, reason, request_id),
    )


async def mark_done(conn: AsyncConnection, request_id: str, team_id: str, help_request_id: str | None) -> None:
    await conn.execute(
        """UPDATE assignment_request SET state = 'done', team_id = %s, help_request_id = %s,
                  finished_at = now() WHERE id = %s""",
        (team_id, help_request_id, request_id),
    )


async def assign_locked(conn: AsyncConnection, district: str) -> tuple[str | None, datetime]:
    """Критична секція: assign_team() блокує рядок district_teams. Повертає (команда | None, now())."""
    cur = await conn.execute("SELECT now() AS now, assign_team(%s, 0) AS team_id", (district,))
    row = await cur.fetchone()
    return row["team_id"], row["now"]


async def get(conn: AsyncConnection, request_id: str) -> dict[str, Any] | None:
    cur = await conn.execute(
        "SELECT id, state, reason, team_id, district_id FROM assignment_request WHERE id = %s", (request_id,)
    )
    return await cur.fetchone()
