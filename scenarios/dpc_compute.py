"""DPC ЛР2 (О2.1–О2.4): розрахунок інтеграла через API; кількість процесів і режим — з --set.

Одна мітка `compute` = час відповіді клієнта; для таблиці прискорення беремо поле wall_s відповіді сервера.

    uv run --no-project --python 3.14 python tools/workload/run.py scenarios/dpc_compute.py \
        --base dpc=http://localhost:8000 --env dpc_token=API_TOKEN \
        --set workers=4 --set mode=local --set n=20000000 --runs 3 --out runs/compute-4
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
from _common import dpc_headers


def validate(bases, settings):
    if "dpc" not in bases:
        raise ValueError("потрібен --base dpc=...")


def scenario(ctx):
    s = ctx.settings
    result = ctx.request(
        "POST",
        "/v1/compute",
        service="dpc",
        headers=dpc_headers(ctx),
        label="compute",
        body={
            "n": int(s.get("n", 20_000_000)),
            "workers": int(s.get("workers", 4)),
            "mode": s.get("mode", "local"),
            "method": s.get("method", "midpoint"),
            "order": s.get("order", "sequential"),
            "start_method": s.get("start_method", "forkserver"),
            **({"processes": int(s["processes"])} if s.get("processes") else {}),
        },
    ).json()["result"]
    if s.get("check", "on") == "on" and s.get("mode", "local") != "none":
        ctx.check(result["within_tolerance"], "результат у допуску від еталона")
    print(
        f"RESULT workers={result['workers']} mode={result['mode']} method={result['method']} n={result['n']} "
        f"start={result['start_method']} wall_s={result['wall_s']} pool_start_s={result['pool_start_s']} "
        f"compute_s={result['compute_s']} abs_error={result['abs_error']:.3e} processes={result['processes']} "
        f"cores={result['cores_available']}",
        flush=True,
    )
    if s.get("profile") == "on":  # профіль частин: процесорний час і повний час кожної частини
        print(
            "PROFILE "
            + " ".join(
                f"part{i}: cpu={p['cpu_s']}s wall={p['wall_s']}s" for i, p in enumerate(result["parts_profile"])
            ),
            flush=True,
        )
