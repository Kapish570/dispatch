"""Web О6.2: збережені запити клієнта попередньої версії (scenarios/compat/client-v1.json, формат таблиці
сумісності каркаса Web) надсилаються новій версії сервера; перевіряються статуси, поля й повтор ключа.

    uv run --no-project --python 3.14 python tools/workload/run.py scenarios/compat_v1.py \
        --base web=http://localhost:8080 --runs 1 --out runs/compat
"""

import json
import sys
from pathlib import Path
from uuid import uuid4

sys.path.insert(0, str(Path(__file__).parent))
from _common import auth, login_all

SAVED = json.loads((Path(__file__).parent / "compat" / "client-v1.json").read_text(encoding="utf-8"))


def validate(bases, settings):
    login_all(bases["web"])


def field(data, dotted):
    for part in dotted.split("."):
        data = data[int(part)] if isinstance(data, list) else data[part]
    return data


def scenario(ctx):
    keys, saved = {}, {}
    for step in SAVED["steps"]:
        headers = auth(ctx, "applicant1")
        if step.get("idempotent"):
            keys[step["name"]] = str(uuid4())
            headers["Idempotency-Key"] = keys[step["name"]]
        if step.get("same_key_as"):
            headers["Idempotency-Key"] = keys[step["same_key_as"]]
        path = step["path"]
        for name, value in saved.items():
            path = path.replace("{" + name + "}", value)
        data = ctx.request(
            step["method"],
            path,
            service="web",
            body=step.get("body"),
            headers=headers,
            expected=(step["status"],),
            label=step["name"],
        ).json()
        for name in step.get("fields", []):
            field(data, name)  # KeyError — старий клієнт не знайде потрібного поля
        if step.get("save"):
            saved[step["save"]] = data["id"]
        if step.get("same_id_as"):
            ctx.check(data["id"] == saved[step["same_id_as"]], f"{step['name']}: інший id")
