"""Пакетний звіт (DPC ЛР4): запуск задачі Spark через spark-runner, публікація, незалежний еталон.

Звіт картки: заявки й час виконання за районами (з'єднання історії з довідником районів, групування).
Результат задача пише в новий каталог /data/reports/runs/<run>; після успіху api атомарно замінює
вказівник /data/reports/current (os.replace) — читач бачить або старий, або новий звіт повністю.
Еталон рахується БЕЗ Spark (pyarrow) на тих самих файлах; порівняння — за ключами, не за порядком:
лічильники й суми хвилин (цілі) — точно, середнє — у межах AVG_TOLERANCE.
"""

import asyncio
import json
import os
from pathlib import Path
from typing import Any

import httpx
import pyarrow.dataset as ds

from ..domain.errors import ReportNotReady
from ..infra import config, db
from ..infra.jsonlog import log

AVG_TOLERANCE = 1e-9
_poller: asyncio.Task | None = None


def paths() -> dict[str, Path]:
    base = Path(config.DATA_DIR)
    return {
        "facts": base / "history",
        "dim": base / "districts",
        "runs": base / "reports" / "runs",
        "current": base / "reports" / "current",
    }


async def refresh(partitions: int = 0, aqe: bool = True, salt: int = 0, broadcast: bool = True) -> dict[str, Any]:
    p = paths()
    args = ["--facts", str(p["facts"]), "--dim", str(p["dim"]), "--out", str(p["runs"] / "{run}")]
    if partitions:
        args += ["--partitions", str(partitions)]
    if salt:
        args += ["--salt", str(salt)]
    args += ["--aqe", "on" if aqe else "off", "--broadcast", "on" if broadcast else "off"]
    async with httpx.AsyncClient(timeout=10) as client:
        reply = await client.post(
            f"{config.RUNNER_URL}/jobs", json={"script": "report.py", "args": args, "py_files": []}
        )
    reply.raise_for_status()
    job = reply.json()
    async with db.connection() as conn:
        await conn.execute("INSERT INTO report_run (run, state) VALUES (%s, 'running')", (job["run"],))
    global _poller
    _poller = asyncio.create_task(_follow(job["run"]))
    log("report.started", run=job["run"], args=args)
    return {"run": job["run"], "state": "running"}


async def _follow(run: str) -> None:
    async with httpx.AsyncClient(timeout=10) as client:
        while True:
            await asyncio.sleep(1)
            job = (await client.get(f"{config.RUNNER_URL}/jobs/{run}")).json()
            if job["state"] != "running":
                break
    state = job["state"]
    if state == "done":
        publish(run)
    async with db.connection() as conn:
        await conn.execute(
            "UPDATE report_run SET state = %s, finished_at = now(), detail = %s WHERE run = %s",
            (state, json.dumps({"seconds": job.get("seconds"), "log": job["log"][-5:]}), run),
        )
    log("report.finished", run=run, state=state, seconds=job.get("seconds"))


def publish(run: str) -> None:
    """Д4.3: вказівник на новий каталог замінюється атомарно (rename у межах одного тому)."""
    p = paths()
    tmp = p["current"].with_suffix(".tmp")
    tmp.write_text(run, encoding="utf-8")
    os.replace(tmp, p["current"])


def _read_rows(path: Path) -> list[dict[str, Any]]:
    table = ds.dataset(str(path), format="parquet").to_table()
    return sorted(table.to_pylist(), key=lambda r: r["district"])


async def current() -> dict[str, Any]:
    async with db.connection() as conn:
        cur = await conn.execute(
            "SELECT run, state, started_at, finished_at FROM report_run ORDER BY started_at DESC LIMIT 1"
        )
        last = await cur.fetchone()
    p = paths()
    if not p["current"].exists():
        if last is None:
            raise ReportNotReady("Звіт ще не запускали: POST /v1/reports/main/refresh")
        return {"state": last["state"], "run": last["run"], "published_run": None, "rows": []}
    published = p["current"].read_text(encoding="utf-8").strip()
    rows = await asyncio.to_thread(_read_rows, p["runs"] / published)
    plan = p["runs"] / published / "_plan.txt"
    return {
        "state": last["state"] if last else "done",
        "run": last["run"] if last else published,
        "published_run": published,
        "rows": rows,
        "plan_file": str(plan) if plan.exists() else None,
    }


def compute_reference() -> list[dict[str, Any]]:
    """Еталон без Spark: суми й лічильники — цілі; середнє = загальна сума / кількість."""
    p = paths()
    facts = ds.dataset(str(p["facts"]), format="parquet").to_table(columns=["district", "minutes"])
    dim = ds.dataset(str(p["dim"]), format="parquet").to_table(columns=["district", "name"])
    grouped = facts.group_by("district").aggregate([("minutes", "count"), ("minutes", "sum")])
    names = dict(zip(dim["district"].to_pylist(), dim["name"].to_pylist(), strict=True))
    rows = []
    for district, count, total in zip(
        grouped["district"].to_pylist(),
        grouped["minutes_count"].to_pylist(),
        grouped["minutes_sum"].to_pylist(),
        strict=True,
    ):
        if district not in names:  # inner join з довідником, як у звіті
            continue
        rows.append(
            {
                "district": district,
                "name": names[district],
                "requests": count,
                "total_minutes": total,
                "avg_minutes": total / count,
            }
        )
    total_rows = facts.num_rows
    hot = max(rows, key=lambda r: r["requests"])
    log("report.reference", rows=total_rows, hot=hot["district"], hot_share=round(hot["requests"] / total_rows, 4))
    return sorted(rows, key=lambda r: r["district"])


def compare(report: list[dict[str, Any]], reference: list[dict[str, Any]]) -> dict[str, Any]:
    by_key = {r["district"]: r for r in report}
    diffs = []
    for ref in reference:
        got = by_key.pop(ref["district"], None)
        if got is None:
            diffs.append({"district": ref["district"], "problem": "missing in report"})
            continue
        for exact in ("requests", "total_minutes"):
            if got[exact] != ref[exact]:
                diffs.append(
                    {"district": ref["district"], "field": exact, "report": got[exact], "reference": ref[exact]}
                )
        if abs(got["avg_minutes"] - ref["avg_minutes"]) > AVG_TOLERANCE * max(1.0, abs(ref["avg_minutes"])):
            diffs.append(
                {
                    "district": ref["district"],
                    "field": "avg_minutes",
                    "report": got["avg_minutes"],
                    "reference": ref["avg_minutes"],
                }
            )
    diffs += [{"district": k, "problem": "extra in report"} for k in by_key]
    return {"equal": not diffs, "differences": diffs, "avg_tolerance": AVG_TOLERANCE}
