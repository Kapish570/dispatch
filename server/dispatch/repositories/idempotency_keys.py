"""Таблиця idempotency_key: ключ, відбиток тіла, стан і збережена відповідь (Web ЛР2, О2.2)."""

from typing import Any

import psycopg
from psycopg import AsyncConnection
from psycopg.types.json import Jsonb

from ..domain.errors import IdempotencyKeyInProgress

TTL = "24 hours"
IN_PROGRESS_WAIT = "1s"


async def insert_processing(conn: AsyncConnection, user_id: str, operation: str, key: str, fp: str) -> bool:
    """Перший крок транзакції: вставка ключа. False — такий ключ уже є.
    Якщо інша транзакція вставила той самий ключ і ще не зафіксувалась, INSERT чекає на індексі;
    довше за IN_PROGRESS_WAIT — ключ «ще обробляється»."""
    await conn.execute(f"SET LOCAL lock_timeout = '{IN_PROGRESS_WAIT}'")
    try:
        cur = await conn.execute(
            f"""INSERT INTO idempotency_key (user_id, operation, key, fingerprint, state, expires_at)
                VALUES (%s, %s, %s, %s, 'processing', now() + interval '{TTL}')
                ON CONFLICT (user_id, operation, key) DO NOTHING
                RETURNING key""",
            (user_id, operation, key, fp),
        )
        inserted = await cur.fetchone()
    except psycopg.errors.LockNotAvailable:
        raise IdempotencyKeyInProgress("Запит із цим ключем ще обробляється, повторіть пізніше") from None
    await conn.execute("SET LOCAL lock_timeout = 0")
    return inserted is not None


async def get(conn: AsyncConnection, user_id: str, operation: str, key: str) -> dict[str, Any]:
    cur = await conn.execute(
        "SELECT fingerprint, state, status_code, response_body, response_headers FROM idempotency_key "
        "WHERE user_id = %s AND operation = %s AND key = %s",
        (user_id, operation, key),
    )
    return await cur.fetchone()


async def complete(
    conn: AsyncConnection,
    user_id: str,
    operation: str,
    key: str,
    status: int,
    body: dict[str, Any],
    headers: dict[str, str],
) -> None:
    await conn.execute(
        """UPDATE idempotency_key SET state = 'completed', status_code = %s, response_body = %s, response_headers = %s
           WHERE user_id = %s AND operation = %s AND key = %s""",
        (status, Jsonb(body), Jsonb(headers), user_id, operation, key),
    )


async def purge_batch(conn: AsyncConnection, batch: int) -> int:
    """Одна порція прострочених ключів; SKIP LOCKED — екземпляри не заважають один одному."""
    cur = await conn.execute(
        """DELETE FROM idempotency_key WHERE ctid IN (
               SELECT ctid FROM idempotency_key WHERE expires_at < now()
               LIMIT %s FOR UPDATE SKIP LOCKED)""",
        (batch,),
    )
    return cur.rowcount
