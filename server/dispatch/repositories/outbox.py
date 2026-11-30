"""Таблиця вихідних подій (Transactional Outbox, Web О4.2) і позначки обробника (О4.3)."""

import uuid
from datetime import datetime
from typing import Any

from psycopg import AsyncConnection
from psycopg.types.json import Jsonb

DOMAIN_EVENTS = "domain-events"
NOTIFICATIONS = "notifications"
TEAM_STATUS = "team-status"  # потік статусів команд для частини DPC (ЛР5)


async def add(conn: AsyncConnection, topic: str, key: str, type_: str, payload: dict[str, Any]) -> str:
    """Записати подію в тій самій транзакції, що змінює предметний стан. Повертає стабільний id."""
    event_id = str(uuid.uuid4())
    await conn.execute(
        "INSERT INTO outbox (id, topic, key, type, payload) VALUES (%s, %s, %s, %s, %s)",
        (event_id, topic, key, type_, Jsonb(payload)),
    )
    return event_id


async def claim_batch(conn: AsyncConnection, limit: int) -> list[dict[str, Any]]:
    """Порція неопублікованих подій. FOR UPDATE SKIP LOCKED: два публікатори не беруть одне й те саме."""
    cur = await conn.execute(
        """SELECT id, topic, key, type, payload, created_at FROM outbox
            WHERE published_at IS NULL ORDER BY created_at, id LIMIT %s FOR UPDATE SKIP LOCKED""",
        (limit,),
    )
    return await cur.fetchall()


async def mark_published(conn: AsyncConnection, ids: list[str]) -> None:
    await conn.execute("UPDATE outbox SET published_at = now() WHERE id = ANY(%s)", (ids,))


async def mark_processed(conn: AsyncConnection, handler: str, event_id: str) -> bool:
    """Позначка «обробник — подія» в транзакції ефекту. False — подію вже оброблено."""
    cur = await conn.execute(
        "INSERT INTO processed_message (handler, event_id) VALUES (%s, %s) ON CONFLICT DO NOTHING RETURNING event_id",
        (handler, event_id),
    )
    return await cur.fetchone() is not None


def envelope(event_id: str, type_: str, entity_id: str, version: int, at: datetime, data: dict) -> dict[str, Any]:
    """Подія містить стабільний id, тип, ідентифікатор і версію сутності та час (О4.2)."""
    return {"id": event_id, "type": type_, "entity_id": entity_id, "version": version, "time": at.isoformat(), **data}
