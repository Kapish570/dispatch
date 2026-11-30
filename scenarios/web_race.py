"""Web ЛР2 (О2.1): 10 одночасних заявок на 3 вільні команди через обидва екземпляри (app-a, app-b).

Очікується рівно 3 × 201 і 7 × 409, жодна команда не призначена двічі (перевіряє scenarios/check_db.sh).
Перед дослідом: docker compose exec -T postgres psql -U app -d app < db/reset_test.sql

    uv run --no-project --python 3.14 python tools/workload/run.py scenarios/web_race.py \
        --base a=http://localhost:8001 --base b=http://localhost:8002 \
        --runs 10 --rate 1000 --concurrency 10 --out runs/web-race
"""

import sys
from pathlib import Path
from threading import Barrier

sys.path.insert(0, str(Path(__file__).parent))
from _common import body, login_all, web_headers

_barrier = None


def validate(bases, settings):
    global _barrier
    if not {"a", "b"} <= set(bases):
        raise ValueError("потрібні --base a=... і --base b=...")
    _barrier = Barrier(int(settings.get("n", 10)), timeout=10)
    login_all(bases["a"])


def scenario(ctx):
    _barrier.wait(timeout=min(10, ctx.remaining()))  # узгоджує початок надсилання
    ctx.request(
        "POST",
        "/v1/requests",
        service="a" if ctx.index % 2 == 0 else "b",
        body=body(ctx.settings.get("district", "saltivka")),
        headers=web_headers(ctx),
        expected=(201, 409),
        label="create",
    )
