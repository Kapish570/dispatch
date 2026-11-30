"""Спільний ресурс — команди району (district_teams, team) і перевірка інваріанта."""

from typing import Any

from psycopg import AsyncConnection


async def get(conn: AsyncConnection, district_id: str) -> dict[str, Any] | None:
    cur = await conn.execute(
        "SELECT district_id, teams_total, busy FROM district_teams WHERE district_id = %s", (district_id,)
    )
    return await cur.fetchone()


async def active_per_team(conn: AsyncConnection, district_id: str) -> list[dict[str, Any]]:
    """Активні призначення за командами: заявки Web і гарячої лінії + призначення режиму без захисту."""
    cur = await conn.execute(
        """
        SELECT team_id, count(*) AS n FROM (
            SELECT team_id FROM help_request
             WHERE district_id = %(d)s AND status IN ('assigned', 'on_way')
            UNION ALL
            SELECT team_id FROM assignment_request
             WHERE district_id = %(d)s AND state = 'done' AND help_request_id IS NULL
        ) a GROUP BY team_id
        """,
        {"d": district_id},
    )
    return await cur.fetchall()


async def first_free_team(conn: AsyncConnection, district_id: str) -> str | None:
    cur = await conn.execute(
        "SELECT id FROM team WHERE district_id = %s AND status = 'free' ORDER BY id LIMIT 1", (district_id,)
    )
    row = await cur.fetchone()
    return row["id"] if row else None


async def unprotected_take(conn: AsyncConnection, district_id: str, team_id: str, busy: int) -> None:
    """Запис БЕЗ блокування (лише дослід режиму unprotected): лічильник береться з раніше прочитаного значення."""
    await conn.execute("UPDATE district_teams SET busy = %s WHERE district_id = %s", (busy + 1, district_id))
    await conn.execute("UPDATE team SET status = 'busy' WHERE id = %s", (team_id,))
