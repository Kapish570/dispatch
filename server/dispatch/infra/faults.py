"""Керовані відмови: `fault("місце")` вбиває процес миттєво, якщо ввімкнено FAULTS=on і є файл
/faults/<місце>. Файл забирається видаленням (атомарно): з кількох процесів, що дійшли до місця
разом, гине один. Docker перезапускає процес (restart: unless-stopped).

Місця: after_commit_before_response (Web ЛР2, О2.3).
"""

import os
from pathlib import Path

from . import config
from .jsonlog import log


def fault(place: str) -> None:
    if not config.FAULTS:
        return
    try:
        (Path(config.FAULT_DIR) / place).unlink()
    except FileNotFoundError:
        return
    log("fault.hit", place=place)
    os._exit(1)
