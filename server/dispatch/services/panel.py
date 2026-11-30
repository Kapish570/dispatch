"""Панель потокового розрахунку (DPC ЛР5): кількість заявок у роботі за районом на кінець кожного
15-хвилинного інтервалу, та пакетний розрахунок тих самих меж для порівняння (О5.5).

Потокова задача (spark/jobs/stream.py) пише фіналізовані зміни інтервалів у panel_delta; стан на межу —
накопичена сума змін до неї (тому новий інтервал не обнуляє стан).
Пакетний розрахунок іде іншим шляхом — прямо за правилом картки: для кожного request_id береться
останній статус за часом події до межі; accepted включає заявку, done виключає.
"""

import json
from collections import defaultdict
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from ..domain.errors import NotFound
from ..infra import config, db

WINDOW = timedelta(minutes=15)
STATUSES = {"accepted", "done"}


async def stream_view(district: str | None = None) -> dict[str, Any]:
    where, params = ("WHERE district = %s", (district,)) if district else ("", ())
    async with db.connection() as conn:
        cur = await conn.execute(
            f"""SELECT district, window_end,
                       sum(delta) OVER (PARTITION BY district ORDER BY window_end) AS in_work, events
                  FROM panel_delta {where} ORDER BY district, window_end""",
            params,
        )
        rows = await cur.fetchall()
    return {
        "items": [
            {
                "district": r["district"],
                "boundary": _iso(r["window_end"]),
                "in_work": int(r["in_work"]),
                "events": r["events"],
            }
            for r in rows
        ]
    }


def _iso(moment: datetime) -> str:
    return moment.astimezone(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _window_end(moment: datetime) -> datetime:
    """Вікна [початок, кінець): подія точно на межі належить наступному вікну."""
    epoch = datetime(1970, 1, 1, tzinfo=UTC)
    n = (moment - epoch) // WINDOW
    return epoch + (n + 1) * WINDOW


def batch(events: list[dict[str, Any]], district: str | None = None) -> list[dict[str, Any]]:
    seen: set[str] = set()
    by_district: dict[str, list[tuple[datetime, str, str]]] = defaultdict(list)
    for e in events:
        if e.get("status") not in STATUSES or e["event_id"] in seen:  # дублі за event_id; tick не рахується
            continue
        seen.add(e["event_id"])
        if district and e["district"] != district:
            continue
        moment = datetime.fromisoformat(e["event_time"])
        by_district[e["district"]].append((moment, e["request_id"], e["status"]))
    rows = []
    for name, items in sorted(by_district.items()):
        items.sort()
        for boundary in sorted({_window_end(t) for t, _, _ in items}):
            last: dict[str, str] = {}
            for t, request_id, status in items:
                if t >= boundary:
                    break
                last[request_id] = status
            rows.append(
                {
                    "district": name,
                    "boundary": _iso(boundary),
                    "in_work": sum(1 for s in last.values() if s == "accepted"),
                }
            )
    return rows


def load_events(source: str) -> list[dict[str, Any]]:
    base = Path(config.DATA_DIR) / "events"
    path = (base / source).resolve()
    if path.parent != base.resolve() or not path.is_file():
        raise NotFound(f"Немає файлу подій {source} у {base}")
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]


def compare(stream_rows: list[dict[str, Any]], batch_rows: list[dict[str, Any]]) -> dict[str, Any]:
    stream_map = {(r["district"], r["boundary"]): r["in_work"] for r in stream_rows}
    batch_map = {(r["district"], r["boundary"]): r["in_work"] for r in batch_rows}
    diffs = [
        {"district": k[0], "boundary": k[1], "stream": stream_map.get(k), "batch": batch_map.get(k)}
        for k in sorted(set(stream_map) | set(batch_map))
        if stream_map.get(k) != batch_map.get(k)
    ]
    return {"equal": not diffs, "differences": diffs[:50], "compared": len(batch_map)}
