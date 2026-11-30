"""Сценарії частини Web: заявка з призначенням команди, список, зміна адреси, скасування, функції персоналу,
довга операція «передати команді».

Кожна зміна предметного стану разом із вихідними подіями (outbox) і сповіщеннями — одна транзакція.
"""

import uuid
from dataclasses import dataclass, field
from typing import Any

from ..domain import cursor, time_rules
from ..domain.errors import (
    DistrictNotFound,
    Forbidden,
    NoFreeTeam,
    NotFound,
    PreconditionFailed,
    PreconditionRequired,
    WrongState,
)
from ..infra import config, db
from ..infra.faults import fault
from ..infra.jsonlog import log
from ..repositories import help_requests as requests_repo
from ..repositories import operations as operations_repo
from ..repositories import outbox
from . import idempotency
from .notify import notify, team_status

CREATE = "POST /v1/requests"
DISPATCH = "POST /v1/requests/{id}/dispatches"
RETRY_AFTER_S = 2


@dataclass
class Result:
    status: int
    body: dict[str, Any]
    headers: dict[str, str] = field(default_factory=dict)
    replayed: bool = False


def view(row: dict[str, Any]) -> dict[str, Any]:
    """Подання заявки: ідентифікатори — рядки, моменти — ISO 8601 зі зміщенням."""
    body = {
        "id": row["id"],
        "district_id": row["district_id"],
        "address": row["address"],
        "kind": row["kind"],
        "kits": row["kits"],
        "team_id": row["team_id"],
        "status": row["status"],
        "channel": row["channel"],
        "version": row["version"],
        "created_at": row["created_at"].isoformat(),
        "accept_deadline": row["accept_deadline"].isoformat() if row["accept_deadline"] else None,
    }
    if config.PRIORITY_ENABLED:  # ЛР6: заявки без пріоритету (до міграції) мають звичайний — 2
        body["priority"] = row.get("priority") or 2
    return body


def operation_view(row: dict[str, Any]) -> dict[str, Any]:
    return {
        "id": row["id"],
        "kind": row["kind"],
        "request_id": row["request_id"],
        "status": row["state"],
        "version": row["version"],
        "result": row["result"],
        "created_at": row["created_at"].isoformat(),
        "updated_at": row["updated_at"].isoformat(),
    }


def etag(row: dict[str, Any]) -> str:
    return f'"v{row["version"]}"'


def _version_from(if_match: str | None) -> int:
    if not if_match:
        raise PreconditionRequired("Для зміни потрібен If-Match із поточним ETag")
    value = if_match.strip().removeprefix("W/").strip('"')
    if not value.startswith("v") or not value[1:].isdigit():
        raise PreconditionFailed("Невідомий ETag")
    return int(value[1:])


async def create(user: dict[str, Any], data: dict[str, Any], idempotency_key: str | None) -> Result:
    """Головна операція (О1.4, О2.1–О2.3). Ключ ідемпотентності, перевірка й зміна ресурсу (команда,
    лічильник району), запис заявки, подій і сповіщення — одна транзакція; відповідь — після фіксації."""
    key = idempotency.require_key(idempotency_key)
    fp = idempotency.fingerprint(data)
    request_id = str(uuid.uuid4())

    async with db.connection() as conn, conn.transaction():
        saved = await idempotency.begin(conn, user["id"], CREATE, key, fp)
        if saved is not None:  # повтор: та сама відповідь, предметна зміна вдруге не виконується
            log("request.replayed", key=key, request=saved["response_body"].get("id"))
            return Result(saved["status_code"], saved["response_body"], saved["response_headers"], replayed=True)

        created_at = await requests_repo.district_now(conn, data["district_id"])
        if created_at is None:
            raise DistrictNotFound(f"Району {data['district_id']} немає")

        # Інваріант за одночасних запитів (О2.1): assign_team() блокує рядок district_teams
        # (SELECT ... FOR UPDATE) — запити обох екземплярів до одного району йдуть по черзі;
        # додатковий захист — унікальний індекс активної заявки команди.
        team_id = await requests_repo.assign_team(conn, data["district_id"], data["kits"])
        if team_id is None:  # виняток усередині transaction() відкочує все, разом із ключем
            raise NoFreeTeam("У районі немає вільної команди з потрібними наборами")

        row = await requests_repo.insert_web(
            conn,
            {
                **data,
                "priority": data.get("priority") or 2,
                "id": request_id,
                "user_id": user["id"],
                "team_id": team_id,
                "created_at": created_at,
                "accept_deadline": time_rules.accept_deadline(created_at),
            },
            with_priority=config.PRIORITY_ENABLED,
        )
        event = {"request_id": request_id, "team_id": team_id, "district": data["district_id"]}
        await outbox.add(conn, outbox.DOMAIN_EVENTS, request_id, "request.created", {**event, "version": 1})
        await outbox.add(conn, outbox.DOMAIN_EVENTS, request_id, "team.assigned", {**event, "version": 1})
        await team_status(conn, row, "accepted", created_at)
        await notify(conn, user["id"], f"{request_id}:assigned", "team.assigned", event)

        body = view(row)
        headers = {"Location": f"/v1/requests/{request_id}", "ETag": etag(row)}
        await idempotency.complete(conn, user["id"], CREATE, key, 201, body, headers)
        # тут транзакцію зафіксовано

    fault("after_commit_before_response")  # О2.3: аварія між фіксацією й відповіддю
    log("request.assigned", request=request_id, team=team_id, district=data["district_id"], key=key)
    return Result(201, body, headers)


async def list_page(user: dict[str, Any], limit: int, cursor_value: str | None) -> tuple[list[dict], str | None]:
    after = cursor.decode(cursor_value) if cursor_value else None
    async with db.connection() as conn:
        rows = await requests_repo.page(conn, user["id"], limit + 1, after)
    page = rows[:limit]
    next_cursor = cursor.encode(page[-1]["created_at"], page[-1]["id"]) if len(rows) > limit else None
    return [view(r) for r in page], next_cursor


async def get_one(user: dict[str, Any], request_id: str) -> tuple[dict[str, Any], str]:
    async with db.connection() as conn:
        row = await requests_repo.get_of_user(conn, request_id, user["id"])
    if row is None:
        raise NotFound()
    return view(row), etag(row)


async def change_address(user: dict[str, Any], request_id: str, address: str, if_match: str | None) -> tuple[dict, str]:
    """PATCH з If-Match (Д2.4): застаріла версія — 412, без заголовка — 428."""
    version = _version_from(if_match)
    async with db.connection() as conn, conn.transaction():
        row = await requests_repo.update_address(conn, request_id, user["id"], version, address)
        if row is None:
            if await requests_repo.get_of_user(conn, request_id, user["id"]) is None:
                raise NotFound()
            raise PreconditionFailed("Заявку вже змінено: перечитайте її й повторіть")
    return view(row), etag(row)


async def cancel(user: dict[str, Any], request_id: str) -> dict[str, Any]:
    """Скасування (new | assigned → cancelled). Повторне скасування повертає зафіксований стан
    і не звільняє команду вдруге (Д2.5): рядок заявки блокується, команда звільняється лише при переході."""
    async with db.connection() as conn, conn.transaction():
        row = await requests_repo.get_of_user(conn, request_id, user["id"], lock=True)
        if row is None:
            raise NotFound()
        if row["status"] == "cancelled":
            return view(row)
        if row["status"] not in ("new", "assigned"):
            raise WrongState(f"Заявку в стані {row['status']} скасувати не можна")
        if row["team_id"]:
            await requests_repo.release_team(conn, row["team_id"])
        row = await requests_repo.set_status(conn, request_id, "cancelled")
        await outbox.add(
            conn,
            outbox.DOMAIN_EVENTS,
            request_id,
            "request.cancelled",
            {"request_id": request_id, "version": row["version"]},
        )
        await team_status(conn, row, "done", await requests_repo.district_now(conn, row["district_id"]))
    return view(row)


async def team_off(staff: dict[str, Any], team_id: str) -> dict[str, Any]:
    """Функція персоналу (О3.2): зняти команду з чергування. Іншим ролям — 403."""
    if staff["role"] != "staff":
        raise Forbidden("Знімати команду з чергування може лише диспетчер")
    async with db.connection() as conn, conn.transaction():
        team = await requests_repo.get_team(conn, team_id)
        if team is None:
            raise NotFound("Команди немає")
        await requests_repo.lock_district_resource(conn, team["district_id"])
        if await requests_repo.active_of_team(conn, team_id) is not None:
            raise WrongState("Команда виконує заявку; зніміть її після завершення")
        updated = await requests_repo.set_team_off(conn, team_id)
        if updated is not None:
            await requests_repo.shrink_district(conn, team["district_id"], was_busy=team["status"] == "busy")
            team = updated
    log("team.off", team=team_id, by=staff["id"])
    return {"id": team["id"], "district_id": team["district_id"], "status": team["status"], "version": team["version"]}


async def complete(staff: dict[str, Any], request_id: str) -> dict[str, Any]:
    """Функція персоналу: заявку виконано (on_way | assigned → done), команда звільняється."""
    if staff["role"] != "staff":
        raise Forbidden("Позначати виконання може лише диспетчер")
    async with db.connection() as conn, conn.transaction():
        row = await requests_repo.lock(conn, request_id)
        if row is None:
            raise NotFound()
        if row["status"] == "done":
            return view(row)
        if row["status"] not in ("assigned", "on_way"):
            raise WrongState(f"Заявку в стані {row['status']} не можна позначити виконаною")
        await requests_repo.release_team(conn, row["team_id"])
        row = await requests_repo.set_status(conn, request_id, "done")
        now = await requests_repo.district_now(conn, row["district_id"])
        await outbox.add(
            conn,
            outbox.DOMAIN_EVENTS,
            request_id,
            "request.done",
            {"request_id": request_id, "version": row["version"]},
        )
        await team_status(conn, row, "done", now)
        await notify(conn, row["user_id"], f"{request_id}:done", "request.done", {"request_id": request_id})
    return view(row)


async def staff_queue(staff: dict[str, Any], limit: int) -> list[dict[str, Any]]:
    """Черга диспетчера; з прапорцем PRIORITY_ENABLED термінові (priority = 1) першими (ЛР6)."""
    if staff["role"] != "staff":
        raise Forbidden("Черга доступна лише диспетчеру")
    async with db.connection() as conn:
        rows = await requests_repo.pending_for_staff(conn, limit, by_priority=config.PRIORITY_ENABLED)
    return [view(r) for r in rows]


async def _reassign_if_expired(conn, row: dict[str, Any]) -> dict[str, Any]:
    """Правило часу картки: команда підтверджує призначення до accept_deadline; заявка рівно на межі строку
    переходить іншій команді. Нова команда береться тим самим правилом assign_team() (стара ще зайнята,
    тож не буде вибрана повторно), стара звільняється — усе в транзакції передачі команді."""
    now = await requests_repo.district_now(conn, row["district_id"])
    if not time_rules.is_accept_expired(row["accept_deadline"], now):
        return row
    new_team = await requests_repo.assign_team(conn, row["district_id"], row["kits"])
    if new_team is None:
        raise NoFreeTeam("Строк підтвердження сплив, а іншої вільної команди в районі немає")
    await requests_repo.release_team(conn, row["team_id"])
    old_team = row["team_id"]
    row = await requests_repo.reassign(conn, row["id"], new_team, time_rules.accept_deadline(now))
    data = {"request_id": row["id"], "old_team_id": old_team, "team_id": new_team}
    await outbox.add(conn, outbox.DOMAIN_EVENTS, row["id"], "team.reassigned", {**data, "version": row["version"]})
    await notify(conn, row["user_id"], f"{row['id']}:reassigned:{row['version']}", "team.reassigned", data)
    log("request.reassigned", request=row["id"], old_team=old_team, team=new_team)
    return row


async def dispatch(user: dict[str, Any], request_id: str, idempotency_key: str | None) -> Result:
    """Довга операція (О4.1): «передати команді» → 202, Location: /v1/operations/{op}, Retry-After.
    Операція й подія dispatch.requested записуються однією транзакцією; брокеру подію надсилає публікатор.
    Повтор із тим самим ключем повертає ту саму операцію."""
    key = idempotency.require_key(idempotency_key)
    fp = idempotency.fingerprint({"request_id": request_id})
    async with db.connection() as conn, conn.transaction():
        saved = await idempotency.begin(conn, user["id"], DISPATCH, key, fp)
        if saved is not None:
            return Result(saved["status_code"], saved["response_body"], saved["response_headers"], replayed=True)
        row = await requests_repo.get_of_user(conn, request_id, user["id"], lock=True)
        if row is None:
            raise NotFound()
        if row["status"] != "assigned":
            raise WrongState(f"Передати команді можна лише призначену заявку (зараз {row['status']})")
        row = await _reassign_if_expired(conn, row)
        op_id = str(uuid.uuid4())
        op = await operations_repo.insert(conn, op_id, user["id"], request_id)
        await outbox.add(
            conn,
            outbox.DOMAIN_EVENTS,
            op_id,
            "dispatch.requested",
            {
                "operation_id": op_id,
                "request_id": request_id,
                "team_id": row["team_id"],
                "user_id": user["id"],
                "version": op["version"],
            },
        )
        body = operation_view(op)
        headers = {"Location": f"/v1/operations/{op_id}", "Retry-After": str(RETRY_AFTER_S)}
        await idempotency.complete(conn, user["id"], DISPATCH, key, 202, body, headers)
    log("operation.created", operation=op_id, request=request_id)
    return Result(202, body, headers)


async def get_operation(user: dict[str, Any], op_id: str) -> tuple[dict[str, Any], dict[str, str]]:
    """Стан операції — лише власнику; незавершена — з Retry-After."""
    async with db.connection() as conn:
        row = await operations_repo.get_of_user(conn, op_id, user["id"])
    if row is None:
        raise NotFound()
    headers = {"Retry-After": str(RETRY_AFTER_S)} if row["state"] in ("pending", "running") else {}
    return operation_view(row), headers
