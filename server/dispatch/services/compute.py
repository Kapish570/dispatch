"""Паралельне чисельне інтегрування (DPC ЛР2, О2.1, О2.3, О2.4).

Схема розрахунку:
  1. (послідовно) поділ [0, n) на `workers` суміжних діапазонів;
  2. (послідовно) запуск пулу процесів ProcessPoolExecutor і прогрів (кожен процес стартує);
  3. (паралельно) кожен процес обчислює локальну суму своєї частини;
  4. (послідовно) об'єднання локальних сум у порядку номерів частин, порівняння з еталоном.
Кроки 1, 2 і 4 — послідовна частина, її час повертається окремо (pool_start_s, combine_s).

Розрахунок виконується в окремому потоці (asyncio.to_thread), тому цикл подій — /health і черга
гарячої лінії — не блокується. Одночасно виконується один розрахунок (семафор), щоб вимірювання
не заважали одне одному.
"""

import asyncio
import multiprocessing as mp
import os
import time
import uuid
from concurrent.futures import ProcessPoolExecutor
from dataclasses import asdict, dataclass
from typing import Any

from ..domain import integral
from ..domain.errors import ComputeFailed, NotFound
from ..infra import config
from ..infra.jsonlog import log

TOLERANCE = 1e-6  # допуск порівняння з еталоном (обґрунтування — README, О2.2)
_one_at_a_time = asyncio.Semaphore(1)
_jobs: dict[str, dict[str, Any]] = {}


@dataclass(frozen=True)
class ComputeParams:
    a: float
    b: float
    n: int
    workers: int
    processes: int | None
    method: str
    order: str
    mode: str
    start_method: str


def physical_cores() -> int:
    try:
        return len(os.sched_getaffinity(0))
    except AttributeError:
        return os.cpu_count() or 1


def run(p: ComputeParams) -> dict[str, Any]:
    """Синхронний розрахунок (виконується в окремому потоці)."""
    t0 = time.perf_counter()
    processes = min(p.processes or p.workers, config.COMPUTE_PROCESSES)
    parts = integral.split(p.n, p.workers)
    ctx = mp.get_context(p.start_method)
    shared = ctx.Value("d", 0.0, lock=p.mode == "lock") if p.mode != "local" else None

    with ProcessPoolExecutor(
        max_workers=processes, mp_context=ctx, initializer=integral.init_shared, initargs=(shared,)
    ) as pool:
        list(pool.map(integral.lam, [0.0] * processes))  # прогрів: кожен процес запускається до вимірювання
        t1 = time.perf_counter()
        futures = [
            pool.submit(integral.timed_part_sum, p.a, p.b, p.n, lo, hi, p.method, p.order, p.mode) for lo, hi in parts
        ]
        done = [f.result() for f in futures]  # у порядку номерів частин — детермінований підсумок
        t2 = time.perf_counter()

    value = sum(d[0] for d in done) if p.mode == "local" else shared.value
    ref = integral.reference(p.a, p.b)
    t3 = time.perf_counter()
    error = value - ref
    return {
        "value": value,
        "reference": ref,
        "error": error,
        "abs_error": abs(error),
        "tolerance": TOLERANCE,
        "within_tolerance": abs(error) <= TOLERANCE,
        "workers": p.workers,
        "processes": processes,
        "parts": [[lo, hi] for lo, hi in parts],
        "method": p.method,
        "order": p.order,
        "mode": p.mode,
        "n": p.n,
        "wall_s": round(t3 - t0, 4),
        "pool_start_s": round(t1 - t0, 4),
        "compute_s": round(t2 - t1, 4),
        "combine_s": round(t3 - t2, 6),
        "cores_available": physical_cores(),
        "parts_profile": [{"cpu_s": round(d[1], 4), "wall_s": round(d[2], 4), "pid": d[3]} for d in done],
        "start_method": p.start_method,
    }


async def _execute(job_id: str, params: ComputeParams) -> None:
    job = _jobs[job_id]
    try:
        async with _one_at_a_time:
            job["state"] = "running"
            job["active_parts"] = params.workers
            job["result"] = await asyncio.to_thread(run, params)
            job["state"] = "done"
            log("compute.done", id=job_id, workers=params.workers, n=params.n, wall_s=job["result"]["wall_s"])
    except Exception as exc:  # noqa: BLE001
        job["state"] = "failed"
        job["error"] = type(exc).__name__
    finally:
        job["active_parts"] = 0


async def submit(params: ComputeParams, background: bool) -> dict[str, Any]:
    """background=True — повертає завдання одразу (стан queued), розрахунок іде у фоні."""
    job_id = str(uuid.uuid4())
    _jobs[job_id] = {"id": job_id, "state": "queued", "active_parts": 0, "result": None, "params": asdict(params)}
    if background:
        asyncio.create_task(_execute(job_id, params))
        return _jobs[job_id]
    await _execute(job_id, params)
    job = _jobs[job_id]
    if job["state"] == "failed":
        raise ComputeFailed(job.get("error"))
    return job


def get(job_id: str) -> dict[str, Any]:
    job = _jobs.get(job_id)
    if job is None:
        raise NotFound("Розрахунок не знайдено")
    return job
