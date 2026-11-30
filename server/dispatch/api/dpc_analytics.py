"""Маршрути аналітики DPC: звіт Spark (ЛР4) і панель потоку team-status (ЛР5)."""

import asyncio
from typing import Annotated, Any

from fastapi import APIRouter, Depends, Query
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field

from ..domain.errors import ReportNotReady
from ..infra import auth
from ..services import panel, reports

router = APIRouter(prefix="/v1", dependencies=[Depends(auth.require_token)])


class Refresh(BaseModel):
    model_config = ConfigDict(extra="forbid")

    partitions: int = Field(default=0, ge=0, le=512)
    aqe: bool = True
    salt: int = Field(default=0, ge=0, le=64, description="О4.4: кількість солей гарячого ключа (0 — без)")
    broadcast: bool = Field(default=True, description="False — з'єднання з перетасуванням (видно перекіс)")


@router.post("/reports/main/refresh", status_code=202)
async def refresh(body: Refresh | None = None) -> JSONResponse:
    body = body or Refresh()
    job = await reports.refresh(body.partitions, body.aqe, body.salt, body.broadcast)
    return JSONResponse(job, status_code=202, headers={"Location": "/v1/reports/main", "Retry-After": "2"})


@router.get("/reports/main")
async def report() -> dict[str, Any]:
    return await reports.current()


@router.get("/reports/main/reference")
async def reference() -> dict[str, Any]:
    rows = await asyncio.to_thread(reports.compute_reference)
    try:
        current = await reports.current()
    except ReportNotReady:  # звіту ще немає: віддаємо лише еталон
        current = None
    comparison = reports.compare(current["rows"], rows) if current and current["rows"] else None
    return {"rows": rows, "comparison_with_published": comparison}


@router.get("/panel")
async def stream_panel(district: str | None = None) -> dict[str, Any]:
    """Лише фіналізовані межі (потокова задача пише інтервал після проходження межі часу подій)."""
    return await panel.stream_view(district)


@router.get("/panel/batch")
async def batch_panel(
    source: Annotated[str, Query(description="файл JSONL у /data/events")] = "control.jsonl",
    district: str | None = None,
) -> dict[str, Any]:
    events = await asyncio.to_thread(panel.load_events, source)
    rows = panel.batch(events, district)
    stream_rows = (await panel.stream_view(district))["items"]
    keys = {r["district"] for r in rows}
    return {
        "items": rows,
        "comparison_with_stream": panel.compare([r for r in stream_rows if r["district"] in keys], rows),
    }
