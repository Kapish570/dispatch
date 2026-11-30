"""Обробник події dispatch.requested (Web О4.3) — окремий процес `python -m dispatch.worker_main`.

1. Позначає операцію running (окрема коротка транзакція — користувач бачить, що робота почалась).
2. Викликає симулятор «зв'язок із командою» POST /dispatch з ключем = id операції та обмеженим часом
   очікування. Зовнішня дія не входить у локальну транзакцію.
3. Однією транзакцією фіксує: позначку «обробник — подія», стан операції, стан заявки, сповіщення
   і вихідні події. Брокеру зсув підтверджується лише після цієї фіксації (infra/broker.consume).
Результати: accepted — успіх (заявка on_way); rejected — відхилення за предметним правилом;
503/тайм-аут — тимчасова недоступність: повтор із паузою (не менше Retry-After) і тим самим ключем.
"""

import asyncio
import json
import random
from typing import Any

import httpx

from ..infra import config, db
from ..infra.faults import fault
from ..infra.jsonlog import log
from ..repositories import help_requests as requests_repo
from ..repositories import operations as operations_repo
from ..repositories import outbox
from .notify import notify

HANDLER = "dispatch-worker"
MAX_ATTEMPTS = 5


class Unavailable(Exception):
    def __init__(self, retry_after: float) -> None:
        super().__init__("external system unavailable")
        self.retry_after = retry_after


async def call_external(client: httpx.AsyncClient, op_id: str, event: dict[str, Any]) -> dict[str, Any]:
    try:
        reply = await client.post(
            config.EXTERNAL_URL,
            json={"request_id": event["request_id"], "team_id": event["team_id"]},
            headers={"Idempotency-Key": op_id},
            timeout=config.EXTERNAL_TIMEOUT_S,
        )
    except httpx.TransportError:  # тайм-аут або немає з'єднання
        raise Unavailable(1.0) from None
    if reply.status_code == 503:
        raise Unavailable(float(reply.headers.get("retry-after", "1")))
    reply.raise_for_status()
    return reply.json()


async def handle_event(event: dict[str, Any], client: httpx.AsyncClient) -> None:
    if event.get("type") != "dispatch.requested":
        return  # інші події цьому обробнику не потрібні
    op_id, event_id = event["operation_id"], event["id"]

    async with db.connection() as conn, conn.transaction():
        op = await operations_repo.lock(conn, op_id)
        if op is None or op["state"] in ("succeeded", "failed"):
            return  # повторна доставка вже обробленої події
        if op["state"] == "pending":
            await operations_repo.set_state(conn, op_id, "running")

    result: dict[str, Any] | None = None
    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            result = await call_external(client, op_id, event)
            break
        except Unavailable as exc:
            pause = max(exc.retry_after, min(8.0, 0.5 * 2**attempt) * random.uniform(0.5, 1.0))
            log("worker.external_unavailable", operation=op_id, attempt=attempt, pause_s=round(pause, 2))
            await asyncio.sleep(pause)

    fault("after_external_before_commit")  # О4.4: ефект у симуляторі є, локально ще не зафіксовано

    async with db.connection() as conn, conn.transaction():
        if not await outbox.mark_processed(conn, HANDLER, event_id):
            return
        request = await requests_repo.lock(conn, event["request_id"])
        if result is not None and result.get("status") == "accepted":
            op = await operations_repo.set_state(conn, op_id, "succeeded", {"effect_id": result["effect_id"]})
            if request["status"] == "assigned":
                request = await requests_repo.set_status(conn, request["id"], "on_way")
            await outbox.add(
                conn,
                outbox.DOMAIN_EVENTS,
                request["id"],
                "team.on_way",
                {"request_id": request["id"], "team_id": request["team_id"], "version": request["version"]},
            )
            await notify(
                conn,
                op["user_id"],
                f"{op_id}:on_way",
                "team.on_way",
                {"request_id": request["id"], "operation_id": op_id},
            )
        else:
            reason = result.get("reason") if result else "external system unavailable"
            op = await operations_repo.set_state(conn, op_id, "failed", {"reason": reason})
            await notify(
                conn,
                op["user_id"],
                f"{op_id}:failed",
                "dispatch.failed",
                {"request_id": request["id"], "operation_id": op_id, "reason": reason},
            )
    log("worker.processed", operation=op_id, state=op["state"])


def decode(raw: bytes) -> dict[str, Any]:
    return json.loads(raw)
