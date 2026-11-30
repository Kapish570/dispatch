"""Процес publisher (Web О4.2): `python -m dispatch.publisher_main`."""

import asyncio

from .infra import background, broker, db
from .services import outbox_publisher


async def main(stop: asyncio.Event) -> None:
    await db.open_pool(size=2)
    producer = None
    while producer is None and not stop.is_set():
        try:
            producer = await broker.start_producer()
        except Exception:  # noqa: BLE001 — брокер ще стартує
            await asyncio.sleep(2)
    if producer is None:
        return

    async def send(topic: str, key: str, value: dict, headers: dict[str, str]) -> None:
        await broker.send(producer, topic, key, value, headers)  # повертається після acks=all

    try:
        await outbox_publisher.run(send, stop)
    finally:
        await producer.stop()
        await db.close_pool()


if __name__ == "__main__":
    background.run(main)
