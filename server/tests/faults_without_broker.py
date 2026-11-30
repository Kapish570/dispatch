"""Перевірка розробника для Web О4.4 без брокера (доставку в compose виконує Kafka — див. scenarios/web_faults.sh).

1. publisher_before_send: процес публікатора аварійно завершується після вибору порції, до надсилання —
   події лишаються неопублікованими; наступний запуск публікує їх із тими самими id.
2. after_external_before_commit: обробник гине після дії симулятора, до локальної фіксації; повтор
   з тим самим ключем постачальника повертає збережений результат — ефект у симуляторі один.

    cd server && FAULTS=on FAULT_DIR=<каталог прапорців> uv run python tests/faults_without_broker.py http://localhost:8080
"""

import asyncio
import json
import subprocess
import sys
import uuid
from pathlib import Path

import httpx
import psycopg

from dispatch.infra import config

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://localhost:8080"
PUBLISH = """
import asyncio, json, sys
from dispatch.infra import db
from dispatch.services import outbox_publisher
async def main():
    await db.open_pool(size=1)
    sent = []
    async def send(topic, key, value, headers): sent.append(value)
    while await outbox_publisher.publish_once(send): pass
    print(json.dumps(sent))
asyncio.run(main())
"""
HANDLE = """
import asyncio, json, sys, httpx
from dispatch.infra import db
from dispatch.services import dispatch_worker
async def main():
    await db.open_pool(size=1)
    async with httpx.AsyncClient() as client:
        await dispatch_worker.handle_event(json.loads(sys.argv[1]), client)
asyncio.run(main())
"""


def run(code: str, *args: str) -> subprocess.CompletedProcess:
    return subprocess.run([sys.executable, "-c", code, *args], capture_output=True, text=True, check=False)


async def main() -> None:
    async with httpx.AsyncClient(base_url=BASE, timeout=30) as web:
        token = (await web.post("/v1/auth/login", json={"login": "applicant2", "password": "applicant2-pass"})).json()
        auth = {"Authorization": f"Bearer {token['access_token']}"}
        run(PUBLISH)  # спершу публікуємо все, що вже накопичилось
        created = (
            await web.post(
                "/v1/requests",
                headers={**auth, "Idempotency-Key": str(uuid.uuid4())},
                json={"district_id": "center", "address": "вул. Тест, 2", "kind": "food"},
            )
        ).json()
        op = (
            await web.post(
                f"/v1/requests/{created['id']}/dispatches", headers={**auth, "Idempotency-Key": str(uuid.uuid4())}
            )
        ).json()

        Path(config.FAULT_DIR, "publisher_before_send").touch()
        crashed = run(PUBLISH)
        with psycopg.connect(config.DATABASE_URL) as conn:
            pending = conn.execute("SELECT id FROM outbox WHERE published_at IS NULL ORDER BY id").fetchall()
        print(f"1) publisher_before_send: код завершення {crashed.returncode}, неопублікованих подій {len(pending)}")
        retried = json.loads(run(PUBLISH).stdout.strip().splitlines()[-1])
        same = sorted(p[0] for p in pending) == sorted(m["id"] for m in retried)
        print(f"   після перезапуску опубліковано {len(retried)} подій, ті самі id: {same}")
        event = next(m for m in retried if m["type"] == "dispatch.requested")

        Path(config.FAULT_DIR, "after_external_before_commit").touch()
        crashed = run(HANDLE, json.dumps(event))
        state = (await web.get(f"/v1/operations/{op['id']}", headers=auth)).json()["status"]
        print(f"2) after_external_before_commit: код завершення {crashed.returncode}, стан операції {state}")
        run(HANDLE, json.dumps(event))  # повторна доставка після перезапуску
        run(HANDLE, json.dumps(event))  # і ще одна — позначка «обробник — подія» не дає повторної обробки
        final = (await web.get(f"/v1/operations/{op['id']}", headers=auth)).json()
        effects = (await httpx.AsyncClient().get("http://localhost:8090/effects", params={"key": op["id"]})).json()
        with psycopg.connect(config.DATABASE_URL) as conn:
            notes = conn.execute(
                "SELECT count(*) FROM notification WHERE event_id LIKE %s", (f"{op['id']}:%",)
            ).fetchone()[0]
        print(
            f"   після повтору: операція {final['status']} {final['result']}, ефектів за ключем "
            f"{effects['effects'][op['id']]['effects']}, сповіщень операції {notes}"
        )


asyncio.run(main())
