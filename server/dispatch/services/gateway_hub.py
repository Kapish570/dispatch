"""З'єднання WebSocket одного шлюзу (Web О5.1–О5.2).

Кожен шлюз читає ВСІ повідомлення теми notifications через власну групу споживачів (gateway-a,
gateway-b) і надсилає сповіщення лише тим з'єднанням потрібного користувача, які тримає сам.
Користувач з'єднання береться з квитка, а не від клієнта. Зв'язок сесії зі з'єднаннями: кожне
з'єднання пам'ятає session_id квитка; подія session.closed (вихід) закриває всі з'єднання цієї
сесії кодом 1008 на обох шлюзах.
"""

import asyncio
import contextlib
import json
from dataclasses import dataclass, field
from typing import Any

from fastapi import WebSocket

from ..infra.jsonlog import log

POLICY_VIOLATION = 1008
SERVICE_RESTART = 1012


@dataclass(eq=False)
class Connection:
    socket: WebSocket
    user_id: str
    session_id: str
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)


class Hub:
    def __init__(self) -> None:
        self.by_user: dict[str, set[Connection]] = {}

    def add(self, conn: Connection) -> None:
        self.by_user.setdefault(conn.user_id, set()).add(conn)

    def remove(self, conn: Connection) -> None:
        conns = self.by_user.get(conn.user_id)
        if conns is not None:
            conns.discard(conn)
            if not conns:
                del self.by_user[conn.user_id]

    def count(self) -> int:
        return sum(len(c) for c in self.by_user.values())

    async def _send(self, conn: Connection, text: str) -> None:
        try:
            async with conn.lock:
                await conn.socket.send_text(text)
        except Exception:  # noqa: BLE001 — з'єднання вже закрите: приберемо його
            self.remove(conn)

    async def on_message(self, message: dict[str, Any]) -> None:
        kind = message.get("kind")
        if kind == "notification":
            text = json.dumps(
                {
                    "position": message["position"],
                    "kind": message["type"],
                    "payload": message["data"],
                    "created_at": message.get("created_at"),
                },
                ensure_ascii=False,
            )
            targets = list(self.by_user.get(message["user_id"], ()))
            await asyncio.gather(*(self._send(c, text) for c in targets))
            if targets:
                log("ws.delivered", user=message["user_id"], position=message["position"], connections=len(targets))
        elif kind == "session.closed":
            targets = [c for c in self.by_user.get(message["user_id"], ()) if c.session_id == message["session_id"]]
            for conn in targets:
                await self.close(conn, POLICY_VIOLATION, "logged out")
            if targets:
                log("ws.session_closed", session=message["session_id"], connections=len(targets))

    async def close(self, conn: Connection, code: int, reason: str) -> None:
        self.remove(conn)
        with contextlib.suppress(Exception):  # з'єднання вже могло закритися з боку клієнта
            await conn.socket.close(code=code, reason=reason)

    async def close_all(self, code: int, pause_s: float = 0.05) -> None:
        """Коректне завершення шлюзу (О6.3): з'єднання закриваються поступово кодом 1012 —
        клієнти перепідключаються до іншого шлюзу не всі одночасно."""
        for conns in list(self.by_user.values()):
            for conn in list(conns):
                await self.close(conn, code, "gateway restart")
                await asyncio.sleep(pause_s)
