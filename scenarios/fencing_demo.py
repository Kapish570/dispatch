"""DPC О6.2–О6.3: детермінований сценарій двох власників ролі через API ресурсу (стандартна бібліотека).

A реєструє покоління 1 і читає вільну команду; поки A «стоїть на паузі», B реєструє покоління 2 і призначає ту
саму команду на своє завдання; A відновлюється й надсилає запис зі старим поколінням. З перевіркою покоління
ресурс відхиляє запис A (409); з FENCING=off — приймає, і одна команда опиняється на двох завданнях.

    python3 scenarios/fencing_demo.py http://localhost:8000 coord
"""

import json
import sys
import time
import urllib.error
import urllib.request

BASE, DISTRICT = sys.argv[1], sys.argv[2]
TOKEN = "dev-token"


def call(method, path, body=None):
    request = urllib.request.Request(
        BASE + path,
        method=method,
        data=json.dumps(body).encode() if body else None,
        headers={"Authorization": f"Bearer {TOKEN}", "Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(request, timeout=10) as reply:
            return reply.status, json.loads(reply.read() or b"{}")
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read() or b"{}")


base_gen = int(time.time())  # покоління демо більші за будь-які ревізії etcd цього стенда
fenced = call("GET", "/v1/coordinator")[1]["fencing"]
call("POST", "/v1/coordinator/generations", {"owner": "demo-A", "generation": base_gen})
team = call("GET", f"/v1/dispatcher/view?district={DISTRICT}")[1]["free_teams"][0]
call("POST", "/v1/coordinator/generations", {"owner": "demo-B", "generation": base_gen + 1})
status_b, _ = call(
    "POST",
    "/v1/dispatcher/writes",
    {
        "owner": "demo-B",
        "generation": base_gen + 1,
        "action": "assign",
        "district": DISTRICT,
        "task_id": f"B-{base_gen}",
        "team_id": team,
    },
)
status_a, reply_a = call(
    "POST",
    "/v1/dispatcher/writes",
    {
        "owner": "demo-A",
        "generation": base_gen,
        "action": "assign",
        "district": DISTRICT,
        "task_id": f"A-{base_gen}",
        "team_id": team,
    },
)
check = call("GET", f"/v1/history/check?district={DISTRICT}")[1]
print(
    f"  fencing={fenced}: B (покоління {base_gen + 1}) призначив {team} -> {status_b}; "
    f"A (старе покоління {base_gen}) -> {status_a} {reply_a.get('detail', '')}"
)
print(
    f"  команди з кількома завданнями: {check['teams_with_several_tasks']}; прийняті записи старого покоління: "
    f"{len(check['accepted_stale_writes'])}; ok={check['ok']}"
)
