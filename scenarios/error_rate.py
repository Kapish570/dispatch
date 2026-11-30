"""Частка технічних помилок досліду О6.4 за requests.csv засобу tools/workload.

Операція — одна мітка кроку одного запуску сценарію (create, read, cancel). Технічна помилка —
операція, остання спроба якої має статус 0 або 5xx; 409 (немає вільної команди) — предметна відмова.

    python3 scenarios/error_rate.py runs/update
"""

import csv
import sys
from pathlib import Path

rows = list(csv.DictReader((Path(sys.argv[1]) / "requests.csv").open(encoding="utf-8")))
last: dict[tuple[str, str], int] = {}
retried = 0
for r in rows:
    key = (r["scenario"], r["label"])
    if key in last:
        retried += 1
    last[key] = int(r["status"])
operations = len(last)
technical = sum(1 for s in last.values() if s == 0 or s >= 500)
refusals = sum(1 for s in last.values() if s == 409)
print(
    f"operations={operations} attempts={len(rows)} repeated={retried} technical_errors={technical} "
    f"share={technical / max(operations, 1):.4%} domain_refusals_409={refusals}"
)
