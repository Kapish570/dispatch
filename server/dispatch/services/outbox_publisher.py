"""Публікатор таблиці вихідних подій (Web О4.2) — окремий процес `python -m dispatch.publisher_main`.

Цикл: у транзакції взяти порцію неопублікованих подій (FOR UPDATE SKIP LOCKED), надіслати кожну
в брокер і чекати підтвердження (acks=all), позначити порцію опублікованою, зафіксувати. Аварія до
фіксації (зокрема publisher_before_send) лишає події неопублікованими — після перезапуску вони
підуть знову з тим самим id (доставка «щонайменше раз»; споживачі відкидають дублі за id).
"""

import asyncio
import json
from collections.abc import Awaitable, Callable
from typing import Any

from ..infra import config, db
from ..infra.faults import fault
from ..infra.jsonlog import log
from ..repositories import outbox

Send = Callable[[str, str, dict[str, Any], dict[str, str]], Awaitable[None]]


def message(row: dict[str, Any]) -> dict[str, Any]:
    """Тіло повідомлення: стабільний id, тип, час і дані події (ідентифікатор і версія сутності — у даних)."""
    return {"id": row["id"], "type": row["type"], "time": row["created_at"].isoformat(), **row["payload"]}


async def publish_once(send: Send) -> int:
    async with db.connection() as conn, conn.transaction():
        rows = await outbox.claim_batch(conn, config.OUTBOX_BATCH)
        if not rows:
            return 0
        fault("publisher_before_send")  # О4.4: події зафіксовані в таблиці, але ще не надіслані
        for row in rows:
            await send(row["topic"], row["key"], message(row), {"event-id": row["id"], "type": row["type"]})
        await outbox.mark_published(conn, [r["id"] for r in rows])
    log("outbox.published", events=len(rows), types=sorted({r["type"] for r in rows}))
    return len(rows)


async def run(send: Send, stop: asyncio.Event, idle_s: float = 0.2) -> None:
    while not stop.is_set():
        try:
            n = await publish_once(send)
        except Exception as exc:  # noqa: BLE001 — брокер чи база недоступні: повторимо пізніше
            log("outbox.publish_failed", error=type(exc).__name__, detail=str(exc)[:200])
            n = 0
            await asyncio.sleep(2)
        if n == 0:
            try:
                await asyncio.wait_for(stop.wait(), idle_s)
            except TimeoutError:
                pass


def encode(value: dict[str, Any]) -> bytes:
    return json.dumps(value, ensure_ascii=False).encode()
