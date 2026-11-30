"""Тонкі обгортки над Kafka (aiokafka) — з каркаса курсу Web (server/app/broker.py), без змін логіки.

Публікатор (О4.2) надсилає з acks="all"; обробник (О4.3) і шлюзи (О5.2) читають тему й
підтверджують зсув лише після того, як `handle` завершився (тобто після фіксації в базі).
"""

import json
from collections.abc import Awaitable, Callable

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from aiokafka.structs import ConsumerRecord

from . import config


async def start_producer() -> AIOKafkaProducer:
    """acks="all": send() returns after the broker stored the message (O4.2 relies on this)."""
    producer = AIOKafkaProducer(bootstrap_servers=config.KAFKA_BOOTSTRAP, acks="all", enable_idempotence=True)
    await producer.start()
    return producer


async def send(
    producer: AIOKafkaProducer, topic: str, key: str, value: dict, headers: dict[str, str] | None = None
) -> None:
    await producer.send_and_wait(
        topic,
        key=key.encode(),
        value=json.dumps(value, ensure_ascii=False).encode(),
        headers=[(name, data.encode()) for name, data in (headers or {}).items()],
    )


async def consume(
    topic: str,
    group_id: str,
    handle: Callable[[ConsumerRecord], Awaitable[None]],
    *,
    offset_reset: str = "earliest",
    stop: Callable[[], bool] = lambda: False,
) -> None:
    """Читає `topic` у групі `group_id`; зсув підтверджується лише після повернення з `handle`.

    Якщо `handle` кидає виняток, зсув не підтверджено: після перезапуску повідомлення прийде знову.
    `stop()` перевіряється між повідомленнями — коректне завершення (О6.3) не обриває обробку посередині.
    """
    consumer = AIOKafkaConsumer(
        topic,
        bootstrap_servers=config.KAFKA_BOOTSTRAP,
        group_id=group_id,
        enable_auto_commit=False,
        auto_offset_reset=offset_reset,
    )
    await consumer.start()
    try:
        while not stop():
            batch = await consumer.getmany(timeout_ms=500, max_records=20)
            for records in batch.values():
                for record in records:
                    await handle(record)
                    await consumer.commit()
    finally:
        await consumer.stop()
