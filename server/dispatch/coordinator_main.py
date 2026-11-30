"""Координатор ролі «диспетчер команд» (DPC ЛР6), coordinator-a і coordinator-b: `python -m dispatch.coordinator_main`.

Основа — заготовка каркаса DPC (coordinator/main.py) і клієнт etcd з каркаса (infra/etcd.py).
  1. Оренда etcd з TTL = LEASE_TTL_S (≤ 5 с) і продовженням кожні TTL/3.
  2. Ключ ролі створюється з цією орендою лише якщо його немає (одна транзакція etcd, compare CREATE = 0).
  3. Покоління — create_revision ключа ролі: зростає з кожним новим власником, не залежить від годинника.
  4. Покоління реєструється на ресурсі й надсилається з кожним записом — перевіряє ресурс, не координатор.
  5. Без ролі — чекає, поки ключ зникне (оренда власника спливла), і пробує знову.
Дослід паузи: kill -STOP <pid A>; sleep 9; kill -CONT <pid A> (у Docker: docker compose pause/unpause).
"""

import json
import os
import signal
import sys
import threading
import time
from datetime import UTC, datetime
from typing import Any

import httpx

from .infra.etcd import Etcd, b64

INSTANCE = os.environ.get("INSTANCE", "coordinator")
ETCD_URL = os.environ.get("ETCD_URL", "http://localhost:2379")
API_URL = os.environ.get("API_URL", "http://localhost:8000")
API_TOKEN = os.environ.get("API_TOKEN", "dev-token")
LEASE_TTL_S = int(os.environ.get("LEASE_TTL_S", "5"))
DISTRICT = os.environ.get("COORD_DISTRICT", "coord")
WORK_MS = int(os.environ.get("WORK_MS", "500"))  # «підготовка призначення» між читанням стану й записом
ROLE_KEY = "/roles/team-dispatcher"

stop = threading.Event()


def log(event: str, **fields: Any) -> None:
    line = {"time": datetime.now(UTC).isoformat(timespec="milliseconds"), "instance": INSTANCE, "event": event}
    sys.stdout.write(json.dumps({**line, **fields}, ensure_ascii=False) + "\n")
    sys.stdout.flush()


class Role:
    def __init__(self, etcd: Etcd) -> None:
        self.etcd = etcd
        self.lease: str | None = None
        self.generation: int | None = None
        self.lost = threading.Event()

    def try_acquire(self) -> bool:
        lease = self.etcd.grant(LEASE_TTL_S)
        reply = self.etcd.txn(
            compare=[{"key": b64(ROLE_KEY), "target": "CREATE", "create_revision": "0", "result": "EQUAL"}],
            success=[{"request_put": {"key": b64(ROLE_KEY), "value": b64(INSTANCE), "lease": lease}}],
        )
        if not reply.get("succeeded"):
            self.etcd.revoke(lease)
            return False
        current = self.etcd.get(ROLE_KEY)
        if current is None or current["value"] != INSTANCE:
            return False
        self.lease, self.generation = lease, current["create_revision"]
        self.lost.clear()
        threading.Thread(target=self._keepalive, daemon=True).start()
        return True

    def _keepalive(self) -> None:
        """Продовження оренди частіше за TTL; втрата оренди — негайно припинити записи."""
        while not stop.is_set() and not self.lost.is_set():
            try:
                if self.etcd.keepalive(self.lease) <= 0:
                    break
            except OSError:
                pass
            time.sleep(LEASE_TTL_S / 3)
        self.lost.set()
        log("role.lost", generation=self.generation)


class Api:
    def __init__(self) -> None:
        self.client = httpx.Client(base_url=API_URL, headers={"Authorization": f"Bearer {API_TOKEN}"}, timeout=5)

    def register(self, generation: int) -> bool:
        reply = self.client.post("/v1/coordinator/generations", json={"owner": INSTANCE, "generation": generation})
        return reply.status_code == 201

    def view(self) -> dict[str, Any]:
        reply = self.client.get("/v1/dispatcher/view", params={"district": DISTRICT})
        reply.raise_for_status()
        return reply.json()

    def write(self, generation: int, action: str, task_id: str, team_id: str | None) -> httpx.Response:
        return self.client.post(
            "/v1/dispatcher/writes",
            json={
                "owner": INSTANCE,
                "generation": generation,
                "action": action,
                "district": DISTRICT,
                "task_id": task_id,
                "team_id": team_id,
            },
        )


def lead(role: Role, api: Api) -> None:
    """Робота власника: призначає вільну команду на нове завдання; коли вільних немає — звільняє найстаріше."""
    n = 0
    while not stop.is_set() and not role.lost.is_set():
        view = api.view()
        if view["free_teams"]:
            n += 1
            action, task_id, team_id = "assign", f"{INSTANCE}-g{role.generation}-{n}", view["free_teams"][0]
        elif view["oldest_active_task"]:
            action, task_id, team_id = "release", view["oldest_active_task"]["id"], None
        else:
            time.sleep(0.2)
            continue
        time.sleep(WORK_MS / 1000)  # тут процес може бути призупинено: стан і роль уже перевірені раніше
        reply = api.write(role.generation, action, task_id, team_id)
        if reply.status_code == 200:
            log("dispatcher.write", action=action, task=task_id, team=team_id, generation=role.generation)
        else:
            log(
                "dispatcher.write_rejected",
                action=action,
                task=task_id,
                team=team_id,
                generation=role.generation,
                status=reply.status_code,
                detail=reply.json().get("detail"),
            )
            role.lost.set()  # ресурс бачить новіше покоління: роль втрачено


def main() -> None:
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    etcd, api = Etcd(ETCD_URL), Api()
    while not stop.is_set():
        try:
            etcd.get("/health-probe")
            break
        except OSError:
            time.sleep(1)
    log("coordinator.started", lease_ttl_s=LEASE_TTL_S, district=DISTRICT)

    role = Role(etcd)
    while not stop.is_set():
        try:
            if role.try_acquire():
                log("role.acquired", generation=role.generation)
                if api.register(role.generation):
                    log("generation.registered", generation=role.generation)
                    lead(role, api)
                else:
                    log("generation.refused", generation=role.generation)
                if role.lease and not role.lost.is_set():
                    role.lost.set()
                    etcd.revoke(role.lease)
            else:
                time.sleep(0.25)  # роль зайнята: чекаємо, поки ключ зникне разом з орендою власника
        except (OSError, httpx.HTTPError) as exc:
            log("coordinator.error", error=type(exc).__name__)
            time.sleep(1)
    log("coordinator.stopped")


if __name__ == "__main__":
    main()
