"""DPC ЛР1 (О1.2, О1.4): дзвінки гарячої лінії через чергу — 202, опитування стану, інваріант ресурсу.

    uv run --no-project --python 3.14 python tools/workload/run.py scenarios/dpc_hotline.py \
        --base dpc=http://localhost:8000 --env dpc_token=API_TOKEN --set district=test-race \
        --runs 10 --rate 1000 --concurrency 10 --out runs/dpc-hotline
"""

import sys
from pathlib import Path
from uuid import uuid4

sys.path.insert(0, str(Path(__file__).parent))
from _common import dpc_headers

FINAL = {"done", "rejected", "failed"}


def validate(bases, settings):
    if "dpc" not in bases:
        raise ValueError("потрібен --base dpc=...")


def scenario(ctx):
    district = ctx.settings.get("district", "center")
    request_id = f"hl-{uuid4()}"
    ctx.request(
        "POST",
        "/v1/assignment-requests",
        service="dpc",
        headers=dpc_headers(ctx),
        body={"request_id": request_id, "district": district, "kind": "medicine"},
        expected=(202, 429),
        label="accept",
    )
    state = ctx.poll(
        f"/v1/assignment-requests/{request_id}",
        service="dpc",
        headers=dpc_headers(ctx),
        done=lambda r: r.json()["state"] in FINAL,
        label="state",
        expected=(200, 404),
    ).json()
    ctx.check(state["state"] in {"done", "rejected"}, f"кінцевий стан: {state['state']}")
    resource = ctx.request(
        "GET", f"/v1/district-teams/{district}", service="dpc", headers=dpc_headers(ctx), label="resource"
    ).json()
    ctx.check(resource["invariant_ok"], "команда виконує не більше однієї заявки")
