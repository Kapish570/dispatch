"""Перевірка розробника для Web ЛР4–ЛР5 без брокера: ті самі функції публікатора, обробника й шлюзу,
але повідомлення передаються між ними в процесі, а не через Kafka. Потрібні запущені база, app (через
nginx) і external-sim. У compose доставку виконує Kafka — цей файл її не замінює й не є дослідом.

    cd server && uv run python tests/flow_without_broker.py http://localhost:8080
"""

import asyncio
import json
import sys
import uuid
from collections import Counter

import httpx

from dispatch.infra import db
from dispatch.repositories import outbox
from dispatch.services import dispatch_worker, outbox_publisher
from dispatch.services.gateway_hub import Connection, Hub

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://localhost:8080"


class FakeSocket:
    def __init__(self) -> None:
        self.sent: list[dict] = []
        self.closed: int | None = None

    async def send_text(self, text: str) -> None:
        self.sent.append(json.loads(text))

    async def close(self, code: int, reason: str = "") -> None:
        self.closed = code


async def main() -> None:
    await db.open_pool(size=2)
    messages: list[tuple[str, dict]] = []

    async def send(topic: str, _key: str, value: dict, _headers: dict) -> None:
        messages.append((topic, value))

    async with httpx.AsyncClient(base_url=BASE, timeout=30) as web:
        token = (await web.post("/v1/auth/login", json={"login": "applicant1", "password": "applicant1-pass"})).json()[
            "access_token"
        ]
        auth = {"Authorization": f"Bearer {token}"}
        session_id = "?"
        created = (
            await web.post(
                "/v1/requests",
                headers={**auth, "Idempotency-Key": str(uuid.uuid4())},
                json={"district_id": "center", "address": "вул. Тест, 1", "kind": "food"},
            )
        ).json()
        key = str(uuid.uuid4())
        op1 = await web.post(f"/v1/requests/{created['id']}/dispatches", headers={**auth, "Idempotency-Key": key})
        op2 = await web.post(f"/v1/requests/{created['id']}/dispatches", headers={**auth, "Idempotency-Key": key})
        print(
            "dispatch:",
            op1.status_code,
            op1.headers.get("location"),
            op1.headers.get("retry-after"),
            "| повтор ключа — та сама операція:",
            op1.json()["id"] == op2.json()["id"],
        )

        while await outbox_publisher.publish_once(send):
            pass
        print("опубліковано за темами й типами:", dict(Counter((t, m["type"]) for t, m in messages)))

        hub, socket = Hub(), FakeSocket()
        me = (await web.get("/v1/me", headers=auth)).json()
        hub.add(Connection(socket, me["id"], session_id))
        async with httpx.AsyncClient() as client:
            for topic, message in messages:
                if topic == outbox.DOMAIN_EVENTS:
                    await dispatch_worker.handle_event(message, client)
                    await dispatch_worker.handle_event(message, client)  # повторна доставка — без ефекту
        messages.clear()
        while await outbox_publisher.publish_once(send):
            pass
        for topic, message in messages:
            if topic == outbox.NOTIFICATIONS:
                await hub.on_message(message)
        op = (await web.get(op1.headers["location"], headers=auth)).json()
        print("операція:", op["status"], op["result"])
        print("шлюз надіслав:", [(n["position"], n["kind"]) for n in socket.sent])
        feed = (await web.get("/v1/me/notifications?after=0", headers=auth)).json()
        print("стрічка:", [(n["position"], n["kind"]) for n in feed["items"]][-3:])
        effects = (await httpx.AsyncClient().get("http://localhost:8090/effects", params={"key": op["id"]})).json()
        print("ефекти симулятора за ключем:", effects["effects"])
    await db.close_pool()


asyncio.run(main())
