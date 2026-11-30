"""Задача Ray «обробити дзвінок гарячої лінії» (DPC ЛР3, О3.1, О3.4).

Виконавець робить повільний виклик і передає ЕФЕКТ приймачу (POST RECEIVER_URL); ресурс змінює
приймач. Ключ ефекту — request_id, однаковий у всіх спробах задачі. Після системної відмови
виконавця (аварія процесу) Ray повторює задачу (max_retries), повторна доставка ефекту повертає
збережене рішення. Відмова after_effect_before_ack — після приймання ефекту, до завершення задачі.
Модуль імпортують вузли Ray: той самий образ, той самий пакет dispatch.
"""

import os
import random
import time

import httpx
import ray

from ..infra import config
from ..infra.faults import fault

SLOW_CALL_MS = (200, 900)


@ray.remote(max_retries=3, retry_exceptions=False)
def process_call(effect: dict, receiver_url: str, token: str) -> dict:
    time.sleep(random.uniform(*SLOW_CALL_MS) / 1000)  # повільний виклик «зв'язок із командою»
    reply = httpx.post(receiver_url, json=effect, headers={"Authorization": f"Bearer {token}"}, timeout=30)
    reply.raise_for_status()
    fault("after_effect_before_ack")  # О3.4: ефект прийнято, задача ще не завершилась
    return {**reply.json(), "pid": os.getpid()}


def submit(effect: dict) -> ray.ObjectRef:
    return process_call.remote(effect, config.RECEIVER_URL, config.API_TOKEN)
