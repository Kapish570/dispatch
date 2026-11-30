"""Web ЛР4 (О4.1–О4.3, О4.5): довга операція через API — 202 + Location + Retry-After, повтор ключа
повертає ту саму операцію, опитування з дотриманням Retry-After до кінцевого стану, один ефект у симуляторі.

    uv run --no-project --python 3.14 python tools/workload/run.py scenarios/web_dispatch.py \
        --base web=http://localhost:8080 --base sim=http://localhost:8090 --runs 5 --concurrency 5 \
        --scenario-timeout 90 --out runs/web-dispatch
"""

import sys
from pathlib import Path
from uuid import uuid4

sys.path.insert(0, str(Path(__file__).parent))
from _common import auth, body, login_all


def validate(bases, settings):
    if not {"web", "sim"} <= set(bases):
        raise ValueError("потрібні --base web=... і --base sim=...")
    login_all(bases["web"])


def scenario(ctx):
    headers = auth(ctx)
    created = ctx.request(
        "POST",
        "/v1/requests",
        service="web",
        body=body("center"),
        headers={**headers, "Idempotency-Key": str(uuid4())},
        expected=(201,),
        label="create",
    ).json()
    key = str(uuid4())
    path = f"/v1/requests/{created['id']}/dispatches"
    first = ctx.request(
        "POST", path, service="web", headers={**headers, "Idempotency-Key": key}, expected=(202,), label="dispatch"
    )
    again = ctx.request(
        "POST",
        path,
        service="web",
        headers={**headers, "Idempotency-Key": key},
        expected=(202,),
        label="dispatch-repeat",
    )
    ctx.check(first.json()["id"] == again.json()["id"], "повтор ключа — та сама операція")
    ctx.check(
        "retry-after" in first.headers and first.headers["location"].startswith("/v1/operations/"),
        "202 з Location і Retry-After",
    )

    location = first.headers["location"]
    while True:
        reply = ctx.request("GET", location, service="web", headers=headers, label="operation")
        op = reply.json()
        if op["status"] in ("succeeded", "failed"):
            break
        ctx.wait(float(reply.headers.get("retry-after", "1")))
    effects = ctx.request("GET", f"/effects?key={op['id']}", service="sim", label="sim-effects").json()
    count = effects["effects"][op["id"]]["effects"]
    ctx.check(count == (1 if op["status"] == "succeeded" else 0), f"ефектів за ключем: {count}")
    print(f"RESULT op={op['id']} status={op['status']} result={op['result']} effects={count}", flush=True)
