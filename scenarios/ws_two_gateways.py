# /// script
# requires-python = ">=3.14"
# dependencies = ["websockets>=15", "httpx>=0.28"]
# ///
"""Web О5.1–О5.2: два клієнти ОДНОГО користувача підключені до різних шлюзів (напряму gateway-a і gateway-b),
обидва отримують сповіщення «команда в дорозі»; клієнт іншого користувача — ні. Потім вихід закриває
з'єднання сесії кодом 1008.

    uv run scenarios/ws_two_gateways.py            (система запущена docker compose)
"""

import asyncio
import json
import os
import uuid

import httpx
import websockets

WEB = os.environ.get("WEB_URL", "http://localhost:8080")
GATEWAYS = os.environ.get("GATEWAYS", "ws://localhost:8011,ws://localhost:8012").split(",")
ORIGIN = os.environ.get("CLIENT_ORIGIN", "http://localhost:8081")


async def login(web: httpx.AsyncClient, user: str) -> dict[str, str]:
    token = (await web.post("/v1/auth/login", json={"login": user, "password": f"{user}-pass"})).json()["access_token"]
    return {"Authorization": f"Bearer {token}"}


async def connect(web: httpx.AsyncClient, headers: dict[str, str], gateway: str):
    ticket = (await web.post("/v1/ws-tickets", headers=headers)).json()["ticket"]
    return await websockets.connect(f"{gateway}/v1/ws?ticket={ticket}", origin=ORIGIN)


async def frames(ws, seconds: float) -> list[dict]:
    got = []
    try:
        async with asyncio.timeout(seconds):
            async for raw in ws:
                got.append(json.loads(raw))
    except TimeoutError, websockets.ConnectionClosed:
        pass
    return got


async def main() -> None:
    async with httpx.AsyncClient(base_url=WEB, timeout=30) as web:
        alice, bob = await login(web, "applicant1"), await login(web, "applicant2")
        a1, a2 = await connect(web, alice, GATEWAYS[0]), await connect(web, alice, GATEWAYS[1])
        b1 = await connect(web, bob, GATEWAYS[0])
        created = (
            await web.post(
                "/v1/requests",
                headers={**alice, "Idempotency-Key": str(uuid.uuid4())},
                json={"district_id": "center", "address": "вул. Сумська, 3", "kind": "food"},
            )
        ).json()
        await web.post(
            f"/v1/requests/{created['id']}/dispatches", headers={**alice, "Idempotency-Key": str(uuid.uuid4())}
        )
        got_a1, got_a2, got_b1 = await asyncio.gather(frames(a1, 15), frames(a2, 15), frames(b1, 15))
        print("gateway-a, applicant1:", [(f["position"], f["kind"]) for f in got_a1])
        print("gateway-b, applicant1:", [(f["position"], f["kind"]) for f in got_a2])
        print("gateway-a, applicant2:", [(f["position"], f["kind"]) for f in got_b1], "(чужих сповіщень немає)")
        await web.post("/v1/auth/logout", headers=alice)
        await asyncio.sleep(2)
        print("після виходу:", "a1 закрито кодом", a1.close_code, "| a2 закрито кодом", a2.close_code)
        await b1.close()


asyncio.run(main())
