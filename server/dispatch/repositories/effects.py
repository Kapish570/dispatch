"""Таблиця assignment_effect: приймач ефектів задач Ray (DPC О3.3)."""

from typing import Any

from psycopg import AsyncConnection


async def claim(conn: AsyncConnection, request_id: str) -> dict[str, Any] | None:
    """Перша доставка ефекту вставляє рядок-заготовку й повертає None — рішення приймає викликач.
    Повторна доставка (повтор задачі Ray) збільшує лічильник спроб і повертає збережене рішення.
    Унікальний ключ request_id: одночасні доставки серіалізуються на індексі."""
    cur = await conn.execute(
        """INSERT INTO assignment_effect (request_id, decision) VALUES (%s, 'rejected')
           ON CONFLICT (request_id) DO UPDATE SET attempts = assignment_effect.attempts + 1
           RETURNING decision, team_id, attempts, (xmax = 0) AS inserted""",
        (request_id,),
    )
    row = await cur.fetchone()
    return None if row["inserted"] else row


async def decide(conn: AsyncConnection, request_id: str, decision: str, team_id: str | None) -> None:
    await conn.execute(
        "UPDATE assignment_effect SET decision = %s, team_id = %s WHERE request_id = %s",
        (decision, team_id, request_id),
    )
