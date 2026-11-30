"""Web ЛР6, крок 2: заповнення priority = 2 для наявних заявок порціями (міграція 009 уже застосована).

    python -m dispatch.tools.backfill_priority            # у контейнері: docker compose exec app-a python -m ...
Кожна порція — окрема коротка транзакція (FOR UPDATE SKIP LOCKED): не блокує роботу сервісу. Заявки,
які тим часом вставляє попередня версія (NULL), підбираються наступними проходами. Підсумок — скільки
рядків ще NULL: 0 — можна вмикати PRIORITY_ENABLED і застосовувати міграцію 010.
"""

import argparse
import time

import psycopg

from ..infra import config


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--batch", type=int, default=500)
    parser.add_argument("--pause", type=float, default=0.1)
    args = parser.parse_args()
    total = 0
    with psycopg.connect(config.DATABASE_URL, autocommit=True) as conn:
        while True:
            cur = conn.execute(
                """UPDATE help_request SET priority = 2 WHERE id IN (
                       SELECT id FROM help_request WHERE priority IS NULL LIMIT %s FOR UPDATE SKIP LOCKED)""",
                (args.batch,),
            )
            total += cur.rowcount
            if cur.rowcount < args.batch:
                break
            time.sleep(args.pause)
        left = conn.execute("SELECT count(*) FROM help_request WHERE priority IS NULL").fetchone()[0]
    print(f"backfilled {total} rows, {left} still NULL")


if __name__ == "__main__":
    main()
