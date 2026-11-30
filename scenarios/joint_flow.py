"""Спільний сценарій двох частин: ОДИН ресурс (команди району) змінюють обидва канали.

Заявка з сайту (Web, POST /v1/requests) і дзвінок на гарячу лінію (DPC, POST /v1/assignment-requests)
надходять в один район одночасно. Правило спільне (функція assign_team у базі): жодна команда не отримує двох заявок, 
а сайт і гаряча лінія змінюють один стан — таблиці team і help_request (канали `web` і `hotline`).

    uv run --no-project --python 3.14 python tools/workload/run.py scenarios/joint_flow.py \
        --base web=http://localhost:8080 --base dpc=http://localhost:8000 \
        --env dpc_token=API_TOKEN --set district=test-race --runs 6 --rate 1000 --concurrency 6 \
        --out runs/joint

Перед дослідом: docker compose exec -T postgres psql -U app -d app < db/reset_test.sql
"""

import sys
from pathlib import Path
from uuid import uuid4

sys.path.insert(0, str(Path(__file__).parent))
from _common import body, dpc_headers, login_all, web_headers

FINAL = {"done", "rejected", "failed"}


def validate(bases, settings):
    if not {"web", "dpc"} <= set(bases):
        raise ValueError("потрібні --base web=... і --base dpc=...")
    login_all(bases["web"])


def scenario(ctx):
    district = ctx.settings.get("district", "test-race")
    if ctx.index % 2 == 0:  # парні запуски — сайт, непарні — гаряча лінія
        ctx.request(
            "POST",
            "/v1/requests",
            service="web",
            body=body(district),
            headers=web_headers(ctx),
            expected=(201, 409),
            label="web-create",
        )
        return

    request_id = f"hl-{uuid4()}"
    ctx.request(
        "POST",
        "/v1/assignment-requests",
        service="dpc",
        headers=dpc_headers(ctx),
        body={"request_id": request_id, "district": district, "kind": "food"},
        expected=(202,),
        label="dpc-accept",
    )
    state = ctx.poll(
        f"/v1/assignment-requests/{request_id}",
        service="dpc",
        headers=dpc_headers(ctx),
        done=lambda r: r.json()["state"] in FINAL,
        label="dpc-state",
    ).json()
    ctx.check(state["state"] in {"done", "rejected"}, "гаряча лінія дійшла до кінцевого стану")
    if state["state"] == "done":
        ctx.check(bool(state["team_id"]), "призначено команду")
    resource = ctx.request(
        "GET", f"/v1/district-teams/{district}", service="dpc", headers=dpc_headers(ctx), label="invariant"
    ).json()
    ctx.check(resource["invariant_ok"], "інваріант ресурсу після змін з обох каналів")
