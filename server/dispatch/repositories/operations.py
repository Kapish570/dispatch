"""Довгі операції (таблиця operation, Web О4.1)."""

from typing import Any

from psycopg import AsyncConnection
from psycopg.types.json import Jsonb


async def insert(conn: AsyncConnection, op_id: str, user_id: str, request_id: str) -> dict[str, Any]:
    cur = await conn.execute(
        """INSERT INTO operation (id, user_id, request_id, kind, state)
           VALUES (%s, %s, %s, 'dispatch', 'pending') RETURNING *""",
        (op_id, user_id, request_id),
    )
    return await cur.fetchone()


async def get_of_user(conn: AsyncConnection, op_id: str, user_id: str) -> dict[str, Any] | None:
    cur = await conn.execute("SELECT * FROM operation WHERE id = %s AND user_id = %s", (op_id, user_id))
    return await cur.fetchone()


async def lock(conn: AsyncConnection, op_id: str) -> dict[str, Any] | None:
    cur = await conn.execute("SELECT * FROM operation WHERE id = %s FOR UPDATE", (op_id,))
    return await cur.fetchone()


async def set_state(conn: AsyncConnection, op_id: str, state: str, result: dict | None = None) -> dict[str, Any]:
    cur = await conn.execute(
        """UPDATE operation SET state = %s, result = %s, version = version + 1, updated_at = now()
            WHERE id = %s RETURNING *""",
        (state, Jsonb(result) if result is not None else None, op_id),
    )
    return await cur.fetchone()
