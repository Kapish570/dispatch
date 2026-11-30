"""Поля подій потоку team-status для generate_events.py (--extend tools/generator/events_c30.py).

Генератор каркаса нумерує події за часом (n = 1, 2, ...). Непарна подія — accepted нової заявки,
парна — done заявки, прийнятої LAG пар тому (≈ 15 хв за 40 подій/хв): кожна заявка спершу
приймається, потім завершується, а між ними перебуває «в роботі». Перші парні події, для яких
такої заявки ще немає, — accepted «заявок до початку спостереження» (початковий стан у роботі).
Район і команда визначаються номером заявки, тож у accepted і done однієї заявки вони однакові.
Райони ctl-* — окремі контрольні дані: вони не змішуються із живими подіями сайту.
"""

import hashlib
import random
from typing import Any

LAG = 300
DISTRICTS = ["ctl-a", "ctl-a", "ctl-b", "ctl-c"]  # ctl-a — густонаселений


def _request(n: int) -> tuple[str, str]:
    if n % 2 == 1:
        return f"r-{(n + 1) // 2}", "accepted"
    k = n // 2 - LAG
    return (f"r-{k}", "done") if k >= 1 else (f"w-{n}", "accepted")


def status(n: int, _rnd: random.Random, _row: dict[str, Any]) -> str:
    return _request(n)[1]


def request_id(n: int, _rnd: random.Random, _row: dict[str, Any]) -> str:
    return _request(n)[0]


def district(_n: int, _rnd: random.Random, row: dict[str, Any]) -> str:
    digest = hashlib.blake2b(row["request_id"].encode(), digest_size=4).digest()
    return DISTRICTS[int.from_bytes(digest) % len(DISTRICTS)]


def team_id(_n: int, _rnd: random.Random, row: dict[str, Any]) -> str:
    digest = hashlib.blake2b(row["request_id"].encode(), digest_size=4).digest()
    return f"{row['district']}-t{int.from_bytes(digest) % 40:02d}"
