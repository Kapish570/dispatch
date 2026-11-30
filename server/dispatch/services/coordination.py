"""Ресурс для координаторів ролі «диспетчер команд» (DPC ЛР6, О6.2–О6.3).

Покоління — create_revision ключа ролі в etcd (зростає з кожним новим власником). Новий власник
реєструє покоління на ресурсі; ресурс приймає захищений запис (призначення/звільнення команди) лише
з поточним зареєстрованим поколінням. Перевірка покоління, предметна зміна й запис історії —
одна транзакція (advisory-блокування серіалізує їх із реєстрацією). FENCING=off — дослід без захисту.
"""

import asyncio
from typing import Any

from ..domain.errors import StaleGeneration
from ..infra import config, db
from ..infra.etcd import Etcd
from ..infra.jsonlog import log
from ..repositories import coordination as repo


async def register(owner: str, generation: int) -> dict[str, Any]:
    op = {"owner": owner, "generation": generation, "op": "register"}
    async with db.connection() as conn, conn.transaction():
        await repo.lock(conn)
        current = await repo.current_generation(conn)
        if config.FENCING and current is not None and generation <= current["generation"]:
            await repo.history(conn, op, False, f"generation {generation} <= registered {current['generation']}")
            stale = True
        else:
            await repo.register(conn, generation, owner)
            await repo.history(conn, op, True)
            stale = False
    if stale:
        raise StaleGeneration(f"Покоління {generation} не новіше за зареєстроване")
    log("generation.registered", owner=owner, generation=generation)
    return {"owner": owner, "generation": generation, "registered": True}


async def _check(conn, op: dict[str, Any]) -> str | None:
    """Причина відмови або None. Перевіряється НА РЕСУРСІ, у транзакції запису."""
    if not config.FENCING:
        return None
    current = await repo.current_generation(conn)
    if current is None or op["generation"] != current["generation"]:
        registered = current["generation"] if current else None
        return f"generation {op['generation']} is not the current registered {registered}"
    return None


async def write(
    owner: str, generation: int | None, action: str, district: str, task_id: str, team_id: str | None
) -> dict[str, Any]:
    op = {"owner": owner, "generation": generation, "op": action, "task_id": task_id, "team_id": team_id}
    async with db.connection() as conn, conn.transaction():
        await repo.lock(conn)
        reason = await _check(conn, op)
        if reason is None:
            if action == "assign":
                await repo.assign(conn, task_id, district, team_id, generation)
            else:
                op["team_id"] = await repo.release(conn, task_id)
        await repo.history(conn, op, reason is None, reason)
    if reason is not None:
        log("dispatcher.write_rejected", **op, reason=reason)
        raise StaleGeneration(reason)
    return {**op, "accepted": True}


async def view(district: str) -> dict[str, Any]:
    async with db.connection() as conn:
        teams = await repo.free_teams(conn, district)
        task = await repo.oldest_active_task(conn, district)
    return {"district": district, "free_teams": teams, "oldest_active_task": task}


async def coordinator_state() -> dict[str, Any]:
    """Власник ролі й покоління з etcd та останнє зареєстроване покоління на ресурсі."""
    role = None
    try:
        role = await asyncio.to_thread(Etcd(config.ETCD_URL).get, config.ROLE_KEY)
    except OSError as exc:
        log("etcd.unavailable", error=type(exc).__name__)
    async with db.connection() as conn:
        registered = await repo.current_generation(conn)
    return {
        "owner": role["value"] if role else None,
        "generation": role["create_revision"] if role else None,
        "registered_generation": registered["generation"] if registered else None,
        "registered_owner": registered["owner"] if registered else None,
        "fencing": config.FENCING,
    }


async def history(limit: int, district: str) -> dict[str, Any]:
    async with db.connection() as conn:
        rows = await repo.read_history(conn, limit)
        doubled = await repo.doubled_teams(conn, district)
        stale = await repo.stale_accepted(conn)
    return {
        "items": [{**r, "at": r["at"].isoformat()} for r in rows],
        "check": {
            "district": district,
            "teams_with_several_tasks": doubled,
            "accepted_stale_writes": [{**s, "at": s["at"].isoformat()} for s in stale],
            "ok": not doubled and not stale,
        },
    }
