"""Стан готовності процесу й коректне завершення (Web О6.3, DPC Д1.4).

uvicorn за SIGTERM одразу перестає приймати з'єднання. Щоб балансувальник устиг побачити 503 на
/ready і перестав надсилати нові запити, обробник SIGTERM спершу переводить процес у режим
завершення (draining) на DRAIN_S секунд, а вже потім передає сигнал uvicorn: той дочікується
розпочатих запитів (--timeout-graceful-shutdown) і викликає lifespan-завершення.
"""

import asyncio
import signal

from . import config
from .jsonlog import log

_draining = False


def is_draining() -> bool:
    return _draining


def install_sigterm(on_drain=None) -> None:
    """Викликати в lifespan після старту: перехоплює SIGTERM циклу подій uvicorn."""
    loop = asyncio.get_running_loop()
    original = signal.getsignal(signal.SIGTERM)

    def handler() -> None:
        global _draining
        if _draining:
            return
        _draining = True
        log("process.draining", drain_s=config.DRAIN_S)
        if on_drain:
            loop.create_task(on_drain())

        def stop() -> None:
            # передаємо сигнал uvicorn: він закриває слухач і дочікується розпочатих запитів
            if callable(original):
                original(signal.SIGTERM, None)
            else:
                signal.raise_signal(signal.SIGINT)

        loop.call_later(config.DRAIN_S, stop)

    loop.add_signal_handler(signal.SIGTERM, handler)
