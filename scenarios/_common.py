"""Спільне для сценаріїв: вхід користувачів (ЛР3), заголовки обох частин, тіло заявки."""

import json
import urllib.request
from uuid import uuid4

USERS = ("applicant1", "applicant2")
_tokens: dict[str, str] = {}


def login_all(base: str, users=USERS) -> None:
    """Викликати з validate(): токени кожного користувача отримуються один раз до навантаження."""
    for user in users:
        body = json.dumps({"login": user, "password": f"{user}-pass"}).encode()
        request = urllib.request.Request(
            f"{base}/v1/auth/login", data=body, headers={"Content-Type": "application/json"}
        )
        with urllib.request.urlopen(request, timeout=10) as reply:
            _tokens[user] = json.loads(reply.read())["access_token"]


def token(user: str) -> str:
    return _tokens[user]


def auth(ctx, user: str | None = None) -> dict[str, str]:
    user = user or USERS[ctx.index % len(USERS)]
    return {"Authorization": f"Bearer {_tokens[user]}"}


def web_headers(ctx, key: str | None = None, user: str | None = None) -> dict[str, str]:
    return {**auth(ctx, user), "Idempotency-Key": key or str(uuid4())}


def dpc_headers(ctx) -> dict[str, str]:
    return {"Authorization": f"Bearer {ctx.settings.get('dpc_token', 'dev-token')}"}


def body(district: str, address: str = "вул. Сумська, 1") -> dict[str, object]:
    return {"district_id": district, "address": address, "kind": "medicine", "kits": 1}
