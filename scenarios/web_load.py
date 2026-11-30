"""Web О6.4: тривале навантаження під час поступового оновлення (основа — load.example.py каркаса Web).

Кожен запуск: подати заявку з новим Idempotency-Key, прочитати її, скасувати (команда звільняється).
429 і 503 повторюються з ТИМ САМИМ ключем після Retry-After (не більше `attempts` спроб); 409 «немає
вільної команди» — відмова за предметним правилом, рахується окремо, не як технічна помилка.
Запускайте, поки в іншому терміналі tools/rolling-update.sh замінює app-a і app-b:

    uv run --no-project --python 3.14 python tools/workload/run.py scenarios/web_load.py \
        --base web=http://localhost:8080 --duration 90 --rate 10 --concurrency 10 --out runs/update

Правило підрахунку: технічна помилка — статус 0 (немає відповіді) або 5xx, що лишився після повторів;
частка = технічні помилки / усі операції. Підсумок — scenarios/error_rate.py runs/update.
"""

import sys
from pathlib import Path
from uuid import uuid4

sys.path.insert(0, str(Path(__file__).parent))
from _common import auth, body, login_all

REPEAT = (429, 502, 503)


def validate(bases, settings):
    login_all(bases["web"])


def call(ctx, method, path, *, headers, label, final, body=None):
    attempts = int(ctx.settings.get("attempts", "3"))
    for attempt in range(1, attempts + 1):
        response = ctx.request(
            method, path, service="web", body=body, headers=headers, expected=(*final, *REPEAT), label=label
        )
        if response.status not in REPEAT:
            return response
        if attempt < attempts:
            ctx.wait(float(response.headers.get("retry-after", "1")))
    ctx.check(False, f"{label}: немає кінцевої відповіді після {attempts} спроб")


def scenario(ctx):
    headers = auth(ctx)
    created = call(
        ctx,
        "POST",
        "/v1/requests",
        body=body("center"),
        headers={**headers, "Idempotency-Key": str(uuid4())},
        label="create",
        final=(201, 409),
    )
    if created.status == 409:
        return
    request_id = created.json()["id"]
    call(ctx, "GET", f"/v1/requests/{request_id}", headers=headers, label="read", final=(200,))
    call(ctx, "POST", f"/v1/requests/{request_id}/cancel", headers=headers, label="cancel", final=(200,))
