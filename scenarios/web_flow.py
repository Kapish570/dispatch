"""Web ЛР1 (О1.1–О1.5): головна операція через API — створення, читання, список з курсором, 404/422.

    uv run --no-project --python 3.14 python tools/workload/run.py scenarios/web_flow.py \
        --base web=http://localhost:8080 --runs 5 --out runs/web-flow
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
from _common import auth, body, login_all, web_headers


def validate(bases, settings):
    login_all(bases["web"], ("applicant1", "applicant2", "dispatcher"))


def scenario(ctx):
    user, other_user = ("applicant1", "applicant2") if ctx.index % 2 == 0 else ("applicant2", "applicant1")
    headers = web_headers(ctx, user=user)
    created = ctx.request(
        "POST", "/v1/requests", service="web", body=body("center"), headers=headers, expected=(201,), label="create"
    )
    item = created.json()
    ctx.check(created.headers["location"] == f"/v1/requests/{item['id']}", "Location веде на нову заявку")
    ctx.check(item["status"] == "assigned" and item["team_id"], "команду призначено одразу")

    own = auth(ctx, user)
    one = ctx.request("GET", f"/v1/requests/{item['id']}", service="web", headers=own, label="get")
    ctx.check("etag" in one.headers, "ETag у відповіді")

    page = ctx.request("GET", "/v1/requests?limit=2", service="web", headers=own, label="list").json()
    ctx.check(len(page["items"]) <= 2, "ліміт сторінки")
    if page["next_cursor"]:
        nxt = ctx.request(
            "GET", f"/v1/requests?limit=2&cursor={page['next_cursor']}", service="web", headers=own, label="list-next"
        ).json()
        ids = {i["id"] for i in page["items"]}
        ctx.check(not ids & {i["id"] for i in nxt["items"]}, "сторінки не перетинаються")

    ctx.request("GET", "/v1/requests/no-such-id", service="web", headers=own, expected=(404,), label="get-404")
    ctx.request(
        "POST",
        "/v1/requests",
        service="web",
        headers=web_headers(ctx, user=user),
        body={**body("center"), "kind": "bad"},
        expected=(422,),
        label="create-422",
    )
    ctx.request(
        "POST", "/v1/requests", service="web", headers=own, body=body("center"), expected=(400,), label="create-no-key"
    )

    # ЛР3 (О3.1–О3.2): без токена — 401; чужа заявка — 404, як відсутня; зміна поля стану — 422;
    # функція персоналу для заявника — 403; If-Match: без нього 428, застарілий 412.
    ctx.request("GET", "/v1/requests", service="web", expected=(401,), label="no-token")
    other = auth(ctx, other_user)
    ctx.request("GET", f"/v1/requests/{item['id']}", service="web", headers=other, expected=(404,), label="foreign-404")
    ctx.request(
        "PATCH",
        f"/v1/requests/{item['id']}",
        service="web",
        headers={**own, "If-Match": '"v1"'},
        body={"status": "done"},
        expected=(422,),
        label="patch-status-422",
    )
    ctx.request(
        "PATCH",
        f"/v1/requests/{item['id']}",
        service="web",
        headers=own,
        body={"address": "вул. Нова, 1"},
        expected=(428,),
        label="patch-no-if-match",
    )
    patched = ctx.request(
        "PATCH",
        f"/v1/requests/{item['id']}",
        service="web",
        headers={**own, "If-Match": '"v1"'},
        body={"address": "вул. Нова, 1"},
        label="patch-ok",
    )
    ctx.check(patched.headers["etag"] == '"v2"', "версія зросла")
    ctx.request(
        "PATCH",
        f"/v1/requests/{item['id']}",
        service="web",
        headers={**own, "If-Match": '"v1"'},
        body={"address": "вул. Нова, 2"},
        expected=(412,),
        label="patch-stale",
    )
    ctx.request("POST", "/v1/teams/center-t499/off", service="web", headers=own, expected=(403,), label="staff-403")
    # Д2.5: повторне скасування повертає зафіксований стан і не звільняє команду вдруге
    first = ctx.request("POST", f"/v1/requests/{item['id']}/cancel", service="web", headers=own, label="cancel").json()
    again = ctx.request(
        "POST", f"/v1/requests/{item['id']}/cancel", service="web", headers=own, label="cancel-again"
    ).json()
    ctx.check(first["status"] == again["status"] == "cancelled", "повторне скасування — той самий стан")
