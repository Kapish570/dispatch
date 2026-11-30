"""HTTP-маршрути частини DPC: паралельне інтегрування (ЛР2)."""

from typing import Any, Literal

from fastapi import APIRouter, Depends, Response
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field, model_validator

from ..infra import auth
from ..services import compute

router = APIRouter(prefix="/v1", dependencies=[Depends(auth.require_token)])


class ComputeRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    a: float = 0.0
    b: float = 12.0
    n: int = Field(default=10_000_000, ge=1, le=500_000_000, description="кількість частин поділу")
    workers: Literal[1, 2, 4] = 4  # кількість частин (і процесів, якщо processes не задано)
    processes: int | None = Field(default=None, ge=1, le=4, description="розмір пулу; за замовчуванням = workers")
    method: Literal["midpoint", "trapezoid", "simpson"] = "midpoint"
    order: Literal["sequential", "kahan"] = "sequential"
    mode: Literal["local", "lock", "none"] = "local"
    start_method: Literal["forkserver", "spawn", "fork"] = "forkserver"
    async_: bool = Field(default=False, alias="async")

    @model_validator(mode="after")
    def check(self) -> ComputeRequest:
        if not self.b > self.a:
            raise ValueError("b must be greater than a")
        if self.mode != "local" and self.n > 5_000_000:
            raise ValueError("modes none/lock update a shared value per term: n <= 5 000 000")
        return self


@router.post("/compute")
async def start_compute(req: ComputeRequest, response: Response) -> Any:
    params = compute.ComputeParams(**req.model_dump(exclude={"async_"}))
    job = await compute.submit(params, background=req.async_)
    location = {"Location": f"/v1/compute/{job['id']}"}
    if req.async_:
        return JSONResponse(job, status_code=202, headers=location)
    response.headers.update(location)
    return job


@router.get("/compute/{job_id}")
async def get_compute(job_id: str) -> dict[str, Any]:
    return compute.get(job_id)
