"""Приймач ефекту «підтверджене призначення» (DPC ЛР3, О3.1, О3.3).

Предметний ресурс змінює приймач, а не виконавець Ray. В ОДНІЙ транзакції: захист від повтору
(унікальний ключ request_id), зміна ресурсу (assign_team — те саме правило, що й у Web і ЛР1),
запис заявки й рішення. Повторна доставка того самого ефекту повертає збережене рішення.
"""

import asyncio
from typing import Any

from ..domain import time_rules
from ..infra import config, db
from ..infra.jsonlog import log
from ..repositories import assignment_requests as assignments
from ..repositories import effects as effects_repo
from ..repositories import help_requests
from .notify import team_status

NO_TEAM = "no free team in the district"


async def receive(effect: dict[str, Any]) -> dict[str, Any]:
    if config.RECEIVER_DELAY_MS:  # Д3.4: повільний приймач
        await asyncio.sleep(config.RECEIVER_DELAY_MS / 1000)
    request_id = effect["request_id"]
    async with db.connection() as conn, conn.transaction():
        saved = await effects_repo.claim(conn, request_id)
        if saved is not None:
            log("effect.repeated", request=request_id, attempts=saved["attempts"], decision=saved["decision"])
            return {
                "request_id": request_id,
                "decision": saved["decision"],
                "team_id": saved["team_id"],
                "repeated": True,
            }

        team_id, now = await assignments.assign_locked(conn, effect["district"])
        if team_id is None:
            await effects_repo.decide(conn, request_id, "rejected", None)
            await assignments.finish(conn, request_id, "rejected", NO_TEAM)
        else:
            row = {
                "id": request_id,
                "district_id": effect["district"],
                "address": effect["address"],
                "kind": effect["kind"],
                "team_id": team_id,
                "created_at": now,
                "accept_deadline": time_rules.accept_deadline(now),
            }
            await help_requests.insert_hotline(conn, row)
            await effects_repo.decide(conn, request_id, "assigned", team_id)
            await assignments.mark_done(conn, request_id, team_id, request_id)
            await team_status(conn, row, "accepted", now)
    decision = "assigned" if team_id else "rejected"
    log("effect.accepted", request=request_id, decision=decision, team=team_id)
    return {"request_id": request_id, "decision": decision, "team_id": team_id, "repeated": False}
