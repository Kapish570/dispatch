"""Web ЛР2 (О2.2, О2.3): ключ ідемпотентності — повтор через інший екземпляр, інше тіло, без ключа.

Повторна відправка після «втраченої відповіді» дає ТУ САМУ заявку (Idempotent-Replayed: true).

    uv run --no-project --python 3.14 python tools/workload/run.py scenarios/web_idempotency.py \
        --base a=http://localhost:8001 --base b=http://localhost:8002 --runs 3 --out runs/web-idem
"""

import sys
from pathlib import Path
from uuid import uuid4

sys.path.insert(0, str(Path(__file__).parent))
from _common import auth, body, login_all, web_headers


def validate(bases, settings):
    if not {"a", "b"} <= set(bases):
        raise ValueError("потрібні --base a=... і --base b=...")
    login_all(bases["a"])


def scenario(ctx):
    key = str(uuid4())
    headers = web_headers(ctx, key)
    first = ctx.request(
        "POST", "/v1/requests", service="a", body=body("center"), headers=headers, expected=(201,), label="first"
    )
    again = ctx.request(
        "POST",
        "/v1/requests",
        service="b",
        body=body("center"),
        headers=headers,
        expected=(201,),
        label="replay-other-instance",
    )
    ctx.check(again.headers.get("idempotent-replayed") == "true", "повтор позначено Idempotent-Replayed")
    ctx.check(first.json()["id"] == again.json()["id"], "повтор повернув ту саму заявку")

    ctx.request(
        "POST",
        "/v1/requests",
        service="a",
        body=body("center", "вул. Інша, 2"),
        headers=headers,
        expected=(422,),
        label="same-key-other-body",
    )
    ctx.request(
        "POST", "/v1/requests", service="a", body=body("center"), headers=auth(ctx), expected=(400,), label="no-key"
    )
