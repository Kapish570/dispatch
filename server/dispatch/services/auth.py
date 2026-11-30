"""Вхід, вихід і поточна особа (Web ЛР3, О3.1); квитки WebSocket (ЛР5, О5.1).

Обрано непрозорий токен у заголовку Authorization: Bearer. Сервер зберігає лише SHA-256 токена
в таблиці session (спільній для app-a і app-b), тож вхід працює через обидва екземпляри, а вихід
знищує запис на сервері — старий токен одразу перестає діяти. Строк дії — SESSION_TTL_S.
Cookie не використовується, тому запит зі стороннього сайту не має облікових даних (CSRF неможливий);
клієнт тримає токен у sessionStorage вкладки (README, О3.3).
"""

import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

from ..domain import passwords, tokens
from ..domain.errors import BadCredentials, UserRequired
from ..infra import config, db
from ..infra.jsonlog import log
from ..repositories import outbox
from ..repositories import sessions as sessions_repo
from ..repositories import users as users_repo


async def login(login_name: str, password: str) -> dict[str, Any]:
    async with db.connection() as conn, conn.transaction():
        user = await users_repo.by_login(conn, login_name)
        # однакова відповідь для невідомого логіна й неправильного пароля
        if user is None or not passwords.verify(password, user["password_hash"]):
            raise BadCredentials("Неправильний логін або пароль")
        token = tokens.new_token()
        session = await sessions_repo.create(
            conn, str(uuid.uuid4()), tokens.digest(token), user["id"], config.SESSION_TTL_S
        )
    log("auth.login", user=user["id"], session=session["id"])  # токен і пароль не журналюються
    return {
        "access_token": token,
        "token_type": "Bearer",
        "expires_at": session["expires_at"].isoformat(),
        "user": {"id": user["id"], "login": user["login"], "name": user["name"], "role": user["role"]},
    }


async def authenticate(authorization: str | None) -> dict[str, Any]:
    """Користувач за заголовком Authorization: Bearer <токен>. X-User-Id більше не приймається."""
    scheme, _, token = (authorization or "").partition(" ")
    if scheme.lower() != "bearer" or not token:
        raise UserRequired("Потрібен заголовок Authorization: Bearer <токен>")
    async with db.connection() as conn:
        user = await sessions_repo.user_by_token(conn, tokens.digest(token))
    if user is None:
        raise UserRequired("Сесія не існує або прострочена")
    return user


async def logout(user: dict[str, Any]) -> None:
    """Видаляє сесію й у тій самій транзакції записує подію session.closed: шлюзи закривають
    з'єднання цієї сесії кодом 1008 (О5.1)."""
    async with db.connection() as conn, conn.transaction():
        await sessions_repo.delete(conn, user["session_id"])
        await outbox.add(
            conn,
            outbox.NOTIFICATIONS,
            user["id"],
            "session.closed",
            {"kind": "session.closed", "user_id": user["id"], "session_id": user["session_id"]},
        )
    log("auth.logout", user=user["id"], session=user["session_id"])


async def ws_ticket(user: dict[str, Any]) -> dict[str, Any]:
    ticket = tokens.new_token()
    async with db.connection() as conn:
        await sessions_repo.create_ticket(
            conn, tokens.digest(ticket), user["id"], user["session_id"], config.TICKET_TTL_S
        )
    expires = datetime.now(UTC) + timedelta(seconds=config.TICKET_TTL_S)
    return {"ticket": ticket, "expires_at": expires.isoformat(), "expires_in": config.TICKET_TTL_S}


async def use_ticket(ticket: str | None) -> dict[str, Any] | None:
    if not ticket:
        return None
    async with db.connection() as conn:
        return await sessions_repo.use_ticket(conn, tokens.digest(ticket))
