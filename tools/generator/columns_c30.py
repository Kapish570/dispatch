"""Власні колонки історії C30 для generate_history.py (--extend tools/generator/columns_c30.py).

minutes — час виконання заявки в цілих хвилинах (лічильники й суми звіту мають збігатися з еталоном точно);
у густонаселеному районі (гарячий ключ) черга довша — хвіст розподілу важчий.
"""

import math
import random
from datetime import timedelta
from typing import Any


def minutes(_n: int, rnd: random.Random, row: dict[str, Any]) -> int:
    base = rnd.randint(20, 60)
    tail = int(-math.log(1 - rnd.random()) * (40 if row["district"] == "saltivka" else 15))
    return base + tail


def done(_n: int, _rnd: random.Random, row: dict[str, Any]):
    return row["created"] + timedelta(minutes=row["minutes"])
