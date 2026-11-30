"""Процес worker (Web О4.3): `python -m dispatch.worker_main`; група споживачів GROUP_ID (worker).

SIGTERM: поточне повідомлення доробляється й підтверджується, нове не береться (О6.3).
"""

import asyncio

import httpx

from .infra import background, broker, config, db
from .infra.jsonlog import log
from .repositories import outbox
from .services import dispatch_worker


async def main(stop: asyncio.Event) -> None:
    await db.open_pool(size=4)
    async with httpx.AsyncClient() as client:

        async def handle(record) -> None:
            await dispatch_worker.handle_event(dispatch_worker.decode(record.value), client)

        while not stop.is_set():
            try:
                await broker.consume(outbox.DOMAIN_EVENTS, config.GROUP_ID, handle, stop=stop.is_set)
            except Exception as exc:  # noqa: BLE001 — брокер недоступний: зсув не підтверджено, повторимо
                log("worker.consume_failed", error=type(exc).__name__, detail=str(exc)[:200])
                await asyncio.sleep(2)
    await db.close_pool()


if __name__ == "__main__":
    background.run(main)
