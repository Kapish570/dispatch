"""Черга гарячої лінії (DPC ЛР1): обмежена черга, пул обробників, захист спільного ресурсу.

Запит приймається в ОБМЕЖЕНУ чергу й одразу отримує 202 (повна черга — відмова з Retry-After).
Пул із WORKERS обробників бере запити з черги, виконує повільний виклик «зв'язок із командою»
(200–900 мс) ПОЗА критичною секцією, а потім змінює спільний ресурс — команди району.

Примітив синхронізації черги — asyncio.Queue(maxsize=QUEUE_CAPACITY): обробник, якому нема роботи,
чекає в `await queue.get()`, не займаючи процесора й не блокуючи цикл подій.

Критична секція (RESOURCE_MODE=locked) — транзакція PostgreSQL із блокуванням рядка district_teams
(SELECT … FOR UPDATE у функції assign_team): перевірка й зміна ресурсу атомарні. Те саме правило
застосовує частина Web, тож канали сайту й гарячої лінії не призначать одну команду двічі.
RESOURCE_MODE=unprotected — дослід О1.4: читання й запис окремими командами без блокування.
"""

import asyncio
import random
import time
from collections import deque
from dataclasses import dataclass, field
from typing import Any

from ..domain import time_rules
from ..domain.errors import DuplicateRequest, NotFound, QueueFull, ServiceDraining
from ..domain.timing import Timing
from ..infra import config, db, metrics
from ..infra.jsonlog import log
from ..repositories import assignment_requests as assignments
from ..repositories import district_teams as teams
from ..repositories import help_requests
from .notify import team_status

FINAL = {"done", "rejected", "failed"}
SLOW_CALL_MS = (200, 900)  # картка: «зв'язок із командою», 200–900 мс
UNPROTECTED_GAP_S = 0.05  # проміжок між читанням і записом у режимі без захисту
NO_TEAM = "no free team in the district"


@dataclass(order=True)
class Item:
    """Порядок у черзі: (пріоритет, номер надходження). З ЛР6 термінові (1) обслуговуються першими;
    без прапорця PRIORITY_ENABLED у всіх пріоритет 2 — звичайна черга FIFO."""

    priority: int
    seq: int
    request_id: str = field(compare=False)
    district: str = field(compare=False)
    kind: str = field(compare=False)
    address: str = field(compare=False)
    persisted: asyncio.Future = field(compare=False, default_factory=lambda: asyncio.get_running_loop().create_future())


class AssignmentQueue:
    def __init__(self) -> None:
        self.queue: asyncio.PriorityQueue[Item]
        self.workers: list[asyncio.Task] = []
        self.seq = 0
        self.in_flight = 0  # незавершені задачі Ray (ЛР3, О3.2)
        self.draining = False
        self.processing = 0
        self.rejected_full = 0  # відхилено через повну чергу
        self.rejected_rule = 0  # відхилено за правилом (немає вільної команди)
        self.timings: dict[str, Timing] = {}
        self.completed: deque[float] = deque(maxlen=2000)  # повний час arrived → finished, мс

    # ---------- життєвий цикл ----------
    def start(self) -> None:
        self.queue = asyncio.PriorityQueue(maxsize=config.QUEUE_CAPACITY)
        # ЛР1 — WORKERS обробників у процесі; ЛР3 — IN_FLIGHT_LIMIT диспетчерів, кожен тримає не більше
        # однієї незавершеної задачі Ray: подання нових задач обмежене, решта чекає в черзі ЛР1.
        count = config.IN_FLIGHT_LIMIT if config.EXECUTION == "ray" else config.WORKERS
        self.workers = [asyncio.create_task(self._worker(), name=f"worker-{i}") for i in range(count)]
        metrics.gauge("queue_length", lambda: self.queue.qsize())
        metrics.gauge("queue_capacity", lambda: config.QUEUE_CAPACITY)
        metrics.gauge("workers", lambda: len(self.workers))
        metrics.gauge("processing", lambda: self.processing)
        # незавершені задачі Ray (ЛР3); у режимі local — запити в обробленні пулом
        metrics.gauge("in_flight", lambda: self.in_flight if config.EXECUTION == "ray" else self.processing)
        metrics.gauge("rejected", lambda: self.rejected_full)
        metrics.gauge("rejected_by_rule", lambda: self.rejected_rule)
        # Повний час — від надходження до завершення оброблення (не час HTTP-відповіді).
        metrics.gauge("full_ms_p50", lambda: _pct(list(self.completed), 0.50))
        metrics.gauge("full_ms_p95", lambda: _pct(list(self.completed), 0.95))
        metrics.gauge("full_ms_p99", lambda: _pct(list(self.completed), 0.99))
        log(
            "queue.started",
            capacity=config.QUEUE_CAPACITY,
            workers=count,
            mode=config.RESOURCE_MODE,
            execution=config.EXECUTION,
        )

    async def drain(self, timeout_s: float = 110) -> None:
        """Д1.4: після SIGTERM нові запити отримують 503, усі прийняті обробляються до завершення."""
        self.draining = True
        log("queue.draining", queued=self.queue.qsize(), processing=self.processing)
        try:
            await asyncio.wait_for(self.queue.join(), timeout_s)
        except TimeoutError:
            log("queue.drain_timeout", queued=self.queue.qsize())
        log("queue.drained")

    async def stop(self) -> None:
        for task in self.workers:
            task.cancel()
        await asyncio.gather(*self.workers, return_exceptions=True)

    # ---------- приймання ----------
    async def accept(self, request_id: str, district: str, kind: str, address: str, priority: int = 2) -> None:
        if self.draining:
            raise ServiceDraining("Сервіс завершує роботу, повторіть запит пізніше")
        arrived = time.monotonic()
        self.seq += 1
        item = Item(priority if config.PRIORITY_ENABLED else 2, self.seq, request_id, district, kind, address)
        try:
            # Перевірка місця й постановка в чергу — одна дія без await між ними:
            # у циклі подій її не перерве інша співпрограма.
            self.queue.put_nowait(item)
        except asyncio.QueueFull:
            self.rejected_full += 1
            raise QueueFull("Черга заповнена, повторіть пізніше") from None

        try:
            async with db.connection() as conn:
                mode = "ray" if config.EXECUTION == "ray" else config.RESOURCE_MODE
                inserted = await assignments.insert_queued(conn, request_id, district, kind, address, mode)
        except Exception as exc:
            item.persisted.set_exception(exc)
            raise
        if not inserted:
            item.persisted.set_result(False)  # дубль: обробник пропустить елемент
            raise DuplicateRequest(f"Запит {request_id} уже прийнято")
        self.timings[request_id] = Timing(arrived=arrived)
        item.persisted.set_result(True)

    # ---------- пул обробників ----------
    async def _worker(self) -> None:
        while True:
            item = await self.queue.get()  # порожня черга: обробник чекає тут
            try:
                if not await item.persisted:
                    continue
                await self._process(item)
            except Exception as exc:  # noqa: BLE001 — кожен прийнятий запит має дійти до кінцевого стану
                await self._finish(item.request_id, "failed", f"processing error: {type(exc).__name__}")
            finally:
                self.queue.task_done()

    async def _process(self, item: Item) -> None:
        self.processing += 1
        try:
            if timing := self.timings.get(item.request_id):
                timing.started = time.monotonic()
            async with db.connection() as conn:
                await assignments.set_processing(conn, item.request_id)

            if config.EXECUTION == "ray":
                await self._run_in_ray(item)
                return

            # Повільний виклик — ПОЗА критичною секцією; await не блокує інших обробників і приймання.
            await asyncio.sleep(random.uniform(*SLOW_CALL_MS) / 1000)

            if config.RESOURCE_MODE == "unprotected":
                await self._change_unprotected(item)
            else:
                await self._change_locked(item)
        finally:
            self.processing -= 1

    async def _run_in_ray(self, item: Item) -> None:
        """ЛР3: повільний виклик і доставка ефекту — у задачі Ray; результат чекаємо асинхронно
        (await ObjectRef), тож кожен диспетчер обробляє свою задачу щойно вона готова."""
        from . import ray_tasks  # ray імпортується лише в режимі EXECUTION=ray

        effect = {"request_id": item.request_id, "district": item.district, "kind": item.kind, "address": item.address}
        self.in_flight += 1
        try:
            result = await asyncio.wrap_future(ray_tasks.submit(effect).future())
        finally:
            self.in_flight -= 1
        self._mark_finished(item.request_id, "done" if result["decision"] == "assigned" else "rejected")
        log(
            "assignment.finished",
            request=item.request_id,
            team=result["team_id"],
            via="ray",
            repeated=result["repeated"],
        )

    async def _change_locked(self, item: Item) -> None:
        """Критична секція: перевірка й зміна ресурсу та запис рішення в ОДНІЙ транзакції."""
        async with db.connection() as conn, conn.transaction():
            team_id, now = await assignments.assign_locked(conn, item.district)
            if team_id is None:
                await assignments.finish(conn, item.request_id, "rejected", NO_TEAM)
            else:
                row = {
                    "id": item.request_id,
                    "district_id": item.district,
                    "address": item.address,
                    "kind": item.kind,
                    "team_id": team_id,
                    "created_at": now,
                    "accept_deadline": time_rules.accept_deadline(now),
                }
                await help_requests.insert_hotline(conn, row)
                await assignments.mark_done(conn, item.request_id, team_id, item.request_id)
                await team_status(conn, row, "accepted", now)  # потік team-status для ЛР5
        self._mark_finished(item.request_id, "done" if team_id else "rejected")
        log("assignment.finished", request=item.request_id, team=team_id, district=item.district)

    async def _change_unprotected(self, item: Item) -> None:
        """БЕЗ синхронізації (лише дослід О1.4 на районі test-unprotected): «перевірити» і «записати» —
        окремі команди, між ними інші обробники встигають прочитати той самий стан. Наслідок —
        одна команда на кількох заявках і втрачені оновлення лічильника."""
        async with db.connection() as conn:
            resource = await teams.get(conn, item.district)
            team_id = await teams.first_free_team(conn, item.district)
            if resource is None or team_id is None or resource["busy"] >= resource["teams_total"]:
                await assignments.finish(conn, item.request_id, "rejected", NO_TEAM)
                self._mark_finished(item.request_id, "rejected")
                return

            await asyncio.sleep(UNPROTECTED_GAP_S)  # проміжок між перевіркою й записом

            await teams.unprotected_take(conn, item.district, team_id, resource["busy"])
            await assignments.mark_done(conn, item.request_id, team_id, None)
        self._mark_finished(item.request_id, "done")

    async def _finish(self, request_id: str, state: str, reason: str) -> None:
        async with db.connection() as conn:
            await assignments.finish(conn, request_id, state, reason)
        self._mark_finished(request_id, state)

    def _mark_finished(self, request_id: str, state: str) -> None:
        if timing := self.timings.get(request_id):
            timing.finished = time.monotonic()
            self.completed.append((timing.finished - timing.arrived) * 1000)
        if state == "rejected":
            self.rejected_rule += 1

    # ---------- читання ----------
    async def get_state(self, request_id: str) -> dict[str, Any]:
        async with db.connection() as conn:
            row = await assignments.get(conn, request_id)
        if row is None:
            raise NotFound("Запит не знайдено")
        timing = self.timings.get(request_id)
        if timing and row["state"] in FINAL and timing.first_read is None:
            timing.first_read = time.monotonic()  # позначка видачі — лише після читання результату
        return {
            "id": row["id"],
            "state": row["state"],
            "reason": row["reason"],
            "team_id": row["team_id"],
            "district": row["district_id"],
            "timings_ms": timing.intervals_ms() if timing else None,
            "timings_ordered": timing.ordered() if timing else None,
        }

    async def resource_state(self, district: str) -> dict[str, Any]:
        """Стан ресурсу й перевірка інваріанта «команда виконує одну заявку»."""
        async with db.connection() as conn:
            resource = await teams.get(conn, district)
            if resource is None:
                raise NotFound("Район не знайдено")
            per_team = await teams.active_per_team(conn, district)
        active = sum(r["n"] for r in per_team)
        doubled = [r["team_id"] for r in per_team if r["n"] > 1]
        ok = not doubled and active <= resource["teams_total"] and active == resource["busy"]
        return {
            "district": resource["district_id"],
            "teams_total": resource["teams_total"],
            "busy": resource["busy"],
            "active_assignments": active,
            "teams_with_several_requests": doubled,
            "invariant_ok": ok,
        }


def _pct(values: list[float], q: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    return round(ordered[max(0, min(len(ordered) - 1, round(q * (len(ordered) - 1))))], 1)


assignment_queue = AssignmentQueue()
