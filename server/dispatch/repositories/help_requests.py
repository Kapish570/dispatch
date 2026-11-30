"""Заявки на допомогу (таблиці district, team, help_request)."""

from datetime import datetime
from typing import Any

from psycopg import AsyncConnection


async def district_now(conn: AsyncConnection, district_id: str) -> datetime | None:
    """now() транзакції, якщо район існує; None — району немає."""
    cur = await conn.execute("SELECT now() AS now FROM district WHERE id = %s", (district_id,))
    row = await cur.fetchone()
    return row["now"] if row else None


async def assign_team(conn: AsyncConnection, district_id: str, kits: int) -> str | None:
    """Функція БД assign_team(): блокує рядок district_teams (SELECT ... FOR UPDATE), вибирає вільну
    команду з потрібними наборами й позначає її зайнятою. None — вільної команди немає."""
    cur = await conn.execute("SELECT assign_team(%s, %s) AS team_id", (district_id, kits))
    return (await cur.fetchone())["team_id"]


async def release_team(conn: AsyncConnection, team_id: str) -> None:
    await conn.execute("SELECT release_team(%s)", (team_id,))


async def insert_web(conn: AsyncConnection, row: dict[str, Any], *, with_priority: bool) -> dict[str, Any]:
    """with_priority=False — поведінка попередньої версії (до ЛР6): колонку priority не заповнюємо."""
    columns = ", priority" if with_priority else ""
    values = ", %(priority)s" if with_priority else ""
    cur = await conn.execute(
        f"""
        INSERT INTO help_request (id, user_id, channel, district_id, address, kind, kits,
                                  team_id, status, created_at, accept_deadline{columns})
        VALUES (%(id)s, %(user_id)s, 'web', %(district_id)s, %(address)s, %(kind)s, %(kits)s,
                %(team_id)s, 'assigned', %(created_at)s, %(accept_deadline)s{values})
        RETURNING *
        """,
        row,
    )
    return await cur.fetchone()


async def insert_hotline(conn: AsyncConnection, row: dict[str, Any]) -> None:
    await conn.execute(
        """
        INSERT INTO help_request (id, channel, district_id, address, kind, team_id, status, created_at, accept_deadline)
        VALUES (%(id)s, 'hotline', %(district_id)s, %(address)s, %(kind)s, %(team_id)s, 'assigned',
                %(created_at)s, %(accept_deadline)s)
        """,
        row,
    )


async def page(conn: AsyncConnection, user_id: str, limit: int, after: tuple[datetime, str] | None) -> list[dict]:
    """Власні заявки від найновіших; порядок за парою (created_at, id). Власник — у самому запиті."""
    params: list[Any] = [user_id]
    where = "user_id = %s"
    if after:
        where += " AND (created_at, id) < (%s, %s)"
        params += list(after)
    cur = await conn.execute(
        f"SELECT * FROM help_request WHERE {where} ORDER BY created_at DESC, id DESC LIMIT %s", (*params, limit)
    )
    return await cur.fetchall()


async def get_of_user(conn: AsyncConnection, request_id: str, user_id: str, *, lock: bool = False) -> dict | None:
    """Власник перевіряється в самому запиті: чужа й відсутня заявка не відрізняються (О3.2)."""
    suffix = " FOR UPDATE" if lock else ""
    cur = await conn.execute(
        f"SELECT * FROM help_request WHERE id = %s AND user_id = %s{suffix}", (request_id, user_id)
    )
    return await cur.fetchone()


async def lock(conn: AsyncConnection, request_id: str) -> dict[str, Any] | None:
    cur = await conn.execute("SELECT * FROM help_request WHERE id = %s FOR UPDATE", (request_id,))
    return await cur.fetchone()


async def update_address(
    conn: AsyncConnection, request_id: str, user_id: str, version: int, address: str
) -> dict | None:
    """Умовна зміна (Д2.4): перевірка версії й запис — одна інструкція. None — версія застаріла."""
    cur = await conn.execute(
        """UPDATE help_request SET address = %s, version = version + 1
            WHERE id = %s AND user_id = %s AND version = %s RETURNING *""",
        (address, request_id, user_id, version),
    )
    return await cur.fetchone()


async def reassign(conn: AsyncConnection, request_id: str, team_id: str, deadline: datetime) -> dict[str, Any]:
    cur = await conn.execute(
        """UPDATE help_request SET team_id = %s, accept_deadline = %s, version = version + 1
            WHERE id = %s RETURNING *""",
        (team_id, deadline, request_id),
    )
    return await cur.fetchone()


async def set_status(conn: AsyncConnection, request_id: str, status: str) -> dict[str, Any]:
    cur = await conn.execute(
        "UPDATE help_request SET status = %s, version = version + 1 WHERE id = %s RETURNING *", (status, request_id)
    )
    return await cur.fetchone()


async def active_of_team(conn: AsyncConnection, team_id: str) -> dict[str, Any] | None:
    cur = await conn.execute(
        "SELECT * FROM help_request WHERE team_id = %s AND status IN ('assigned', 'on_way') FOR UPDATE", (team_id,)
    )
    return await cur.fetchone()


async def pending_for_staff(conn: AsyncConnection, limit: int, by_priority: bool) -> list[dict[str, Any]]:
    """Черга диспетчера: призначені, ще не передані команді. З ЛР6 — термінові першими."""
    order = "coalesce(priority, 2), created_at, id" if by_priority else "created_at, id"
    cur = await conn.execute(
        f"SELECT * FROM help_request WHERE status = 'assigned' ORDER BY {order} LIMIT %s", (limit,)
    )
    return await cur.fetchall()


async def set_team_off(conn: AsyncConnection, team_id: str) -> dict[str, Any] | None:
    """Персонал знімає команду з чергування: команда більше не призначається, ресурс району зменшується."""
    cur = await conn.execute(
        "UPDATE team SET status = 'off', version = version + 1 WHERE id = %s AND status <> 'off' RETURNING *",
        (team_id,),
    )
    return await cur.fetchone()


async def get_team(conn: AsyncConnection, team_id: str) -> dict[str, Any] | None:
    cur = await conn.execute("SELECT * FROM team WHERE id = %s", (team_id,))
    return await cur.fetchone()


async def lock_district_resource(conn: AsyncConnection, district_id: str) -> None:
    await conn.execute("SELECT 1 FROM district_teams WHERE district_id = %s FOR UPDATE", (district_id,))


async def shrink_district(conn: AsyncConnection, district_id: str, was_busy: bool) -> None:
    await conn.execute(
        "UPDATE district_teams SET teams_total = teams_total - 1, busy = busy - %s WHERE district_id = %s",
        (1 if was_busy else 0, district_id),
    )
