"""Ключі ідемпотентності головної операції (Web ЛР2, О2.2).

Вимоги методички: заголовок Idempotency-Key обов'язковий; користувач, операція, ключ, відбиток
тіла, стан, відповідь і строк зберігаються В ОДНІЙ транзакції з предметною зміною; повтор із тим
самим тілом — та сама відповідь, з іншим тілом — 422, ключ ще обробляється — 409; прострочені
ключі прибираються порціями.

Атомарність: першим кроком транзакції вставляється рядок ключа (INSERT … ON CONFLICT DO NOTHING),
окремої перевірки «чи є ключ» немає. Якщо предметна операція завершується помилкою (404, 409),
транзакція відкочується разом із ключем: ефекту не було, повтор виконає операцію знову.
"""

import asyncio
import hashlib
import json
from typing import Any

import psycopg
from psycopg import AsyncConnection

from ..domain.errors import (
    IdempotencyKeyInProgress,
    IdempotencyKeyInvalid,
    IdempotencyKeyRequired,
    IdempotencyKeyReused,
)
from ..infra import db
from ..infra.jsonlog import log
from ..repositories import idempotency_keys as repo

PURGE_BATCH = 500
PURGE_EVERY_S = 60


def fingerprint(body: dict[str, Any]) -> str:
    """Відбиток тіла: канонічний JSON (відсортовані ключі, без пробілів) після перевірки моделі,
    тому перестановка полів чи явне значення за замовчуванням відбитка не змінюють."""
    canonical = json.dumps(body, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(canonical.encode()).hexdigest()


def require_key(key: str | None) -> str:
    if not key:
        raise IdempotencyKeyRequired("Для головної операції заголовок Idempotency-Key обов'язковий")
    if not 8 <= len(key) <= 128:
        raise IdempotencyKeyInvalid("Довжина ключа — 8–128 символів")
    return key


async def begin(conn: AsyncConnection, user_id: str, operation: str, key: str, fp: str) -> dict[str, Any] | None:
    """Викликати ПЕРШИМ усередині транзакції. None — ключ новий, виконуйте операцію;
    інакше — збережена відповідь для повтору."""
    if await repo.insert_processing(conn, user_id, operation, key, fp):
        return None
    saved = await repo.get(conn, user_id, operation, key)
    if saved["fingerprint"] != fp:
        raise IdempotencyKeyReused("Цей ключ уже використано з іншим тілом запиту")
    if saved["state"] != "completed":  # рядок зафіксовано без відповіді — не повинно траплятися
        raise IdempotencyKeyInProgress("Запит із цим ключем ще обробляється")
    return saved


async def complete(
    conn: AsyncConnection,
    user_id: str,
    operation: str,
    key: str,
    status: int,
    body: dict[str, Any],
    headers: dict[str, str],
) -> None:
    await repo.complete(conn, user_id, operation, key, status, body, headers)


async def purge_once() -> int:
    async with db.connection() as conn:
        return await repo.purge_batch(conn, PURGE_BATCH)


async def purge_loop() -> None:
    while True:
        try:
            total = 0
            while (n := await purge_once()) > 0:
                total += n
                if n < PURGE_BATCH:
                    break
            if total:
                log("idempotency.purged", rows=total)
        except (psycopg.Error, OSError, RuntimeError) as exc:
            log("idempotency.purge_failed", error=type(exc).__name__)
        await asyncio.sleep(PURGE_EVERY_S)
