"""Покоління ролі «диспетчер команд», захищений запис (призначення команди) та історія (DPC ЛР6)."""

from typing import Any

from psycopg import AsyncConnection

LOCK_KEY = 6006  # транзакційне advisory-блокування: реєстрація покоління й записи йдуть по черзі


async def lock(conn: AsyncConnection) -> None:
    await conn.execute("SELECT pg_advisory_xact_lock(%s)", (LOCK_KEY,))


async def current_generation(conn: AsyncConnection) -> dict[str, Any] | None:
    cur = await conn.execute(
        "SELECT generation, owner, registered_at FROM coordinator_generation ORDER BY generation DESC LIMIT 1"
    )
    return await cur.fetchone()


async def register(conn: AsyncConnection, generation: int, owner: str) -> None:
    await conn.execute("INSERT INTO coordinator_generation (generation, owner) VALUES (%s, %s)", (generation, owner))


async def history(conn: AsyncConnection, op: dict[str, Any], accepted: bool, reason: str | None = None) -> None:
    await conn.execute(
        """INSERT INTO operation_history (owner, generation, op, task_id, team_id, accepted, reason)
           VALUES (%(owner)s, %(generation)s, %(op)s, %(task_id)s, %(team_id)s, %(accepted)s, %(reason)s)""",
        {"task_id": None, "team_id": None, **op, "accepted": accepted, "reason": reason},
    )


async def free_teams(conn: AsyncConnection, district: str) -> list[str]:
    cur = await conn.execute("SELECT id FROM team WHERE district_id = %s AND status = 'free' ORDER BY id", (district,))
    return [r["id"] for r in await cur.fetchall()]


async def oldest_active_task(conn: AsyncConnection, district: str) -> dict[str, Any] | None:
    cur = await conn.execute(
        """SELECT id, team_id FROM dispatch_task WHERE district_id = %s AND released_at IS NULL
            ORDER BY assigned_at LIMIT 1""",
        (district,),
    )
    return await cur.fetchone()


async def assign(conn: AsyncConnection, task_id: str, district: str, team_id: str, generation: int | None) -> None:
    """Захищений запис. Ресурс не перевіряє, чи команда вільна: це рішення власника ролі.
    Захищає лише перевірка покоління (fencing) — без неї застарілий власник призначить зайняту команду."""
    await conn.execute(
        """INSERT INTO dispatch_task (id, district_id, team_id, generation, assigned_at)
           VALUES (%s, %s, %s, %s, clock_timestamp())""",
        (task_id, district, team_id, generation),
    )
    await conn.execute("UPDATE team SET status = 'busy', version = version + 1 WHERE id = %s", (team_id,))


async def release(conn: AsyncConnection, task_id: str) -> str | None:
    cur = await conn.execute(
        "UPDATE dispatch_task SET released_at = clock_timestamp() WHERE id = %s AND released_at IS NULL RETURNING team_id",
        (task_id,),
    )
    row = await cur.fetchone()
    if row is None:
        return None
    await conn.execute(
        """UPDATE team SET status = 'free', version = version + 1 WHERE id = %s
              AND NOT EXISTS (SELECT 1 FROM dispatch_task WHERE team_id = %s AND released_at IS NULL)""",
        (row["team_id"], row["team_id"]),
    )
    return row["team_id"]


async def read_history(conn: AsyncConnection, limit: int) -> list[dict[str, Any]]:
    cur = await conn.execute("SELECT * FROM operation_history ORDER BY id DESC LIMIT %s", (limit,))
    return await cur.fetchall()


async def doubled_teams(conn: AsyncConnection, district: str) -> list[dict[str, Any]]:
    cur = await conn.execute(
        """SELECT team_id, count(*) AS active FROM dispatch_task
            WHERE district_id = %s AND released_at IS NULL GROUP BY team_id HAVING count(*) > 1""",
        (district,),
    )
    return await cur.fetchall()


async def stale_accepted(conn: AsyncConnection) -> list[dict[str, Any]]:
    """Прийняті записи зі старим поколінням ПІСЛЯ реєстрації новішого — порушення fencing."""
    cur = await conn.execute(
        """SELECT h.id, h.at, h.owner, h.generation, h.op, h.task_id, h.team_id
             FROM operation_history h
            WHERE h.accepted AND h.op IN ('assign', 'release')
              AND EXISTS (SELECT 1 FROM coordinator_generation g
                           WHERE g.generation > coalesce(h.generation, 0) AND g.registered_at < h.at)
            ORDER BY h.id"""
    )
    return await cur.fetchall()
