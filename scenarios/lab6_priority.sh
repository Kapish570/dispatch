#!/bin/sh
# Web О6.1: запланована зміна «пріоритет заявок» — розширення, перехідний режим, заповнення порціями,
# прапорець функції, звуження та повернення попередньої версії. Виконувати на окремому стенді:
#   docker compose down -v && MIGRATE_TO=009 PRIORITY_ENABLED=off docker compose up -d --build
#   export API_TOKEN=dev-token
#   sh scenarios/lab6_priority.sh
# Крок 1 (009, розширення) уже застосований; сервер працює як попередня версія (PRIORITY_ENABLED=off).
set -eu
PSQL="${PSQL:-docker compose exec -T postgres psql -U app -d app}"  # psql у контейнері: на хості psql не потрібен
cd "$(dirname "$0")/.."
RUN="${RUN:-uv run --no-project --python 3.14 python tools/workload/run.py}"
nulls() { $PSQL -XAtc "SELECT count(*) FILTER (WHERE priority IS NULL) || ' NULL / ' || count(*) FROM help_request"; }
echo "== 1. схема розширена, стара версія пише заявки без priority"
$RUN scenarios/compat_v1.py --base web=http://localhost:8080 --runs 3 --out "runs/l6-old-$$" | grep scenarios=
echo "   priority: $(nulls)"
echo "== 2. заповнення порціями (стара версія ще працює)"
docker compose exec -T app-a python -m dispatch.tools.backfill_priority --batch 2
echo "   priority: $(nulls)"
echo "== 3. нова поведінка: PRIORITY_ENABLED=on (поступово app-a, app-b)"
PRIORITY_ENABLED=on sh tools/rolling-update.sh app-a app-b
$RUN scenarios/compat_v1.py --base web=http://localhost:8080 --runs 1 --out "runs/l6-new-$$" | grep scenarios=
echo "== 4. звуження: міграція 010 (NOT NULL DEFAULT 2) — лише після перевірки даних"
MIGRATE_TO= docker compose run --rm migrate
echo "== 5. повернення попередньої версії після 010: PRIORITY_ENABLED=off — стара версія працює (DEFAULT 2)"
PRIORITY_ENABLED=off sh tools/rolling-update.sh app-a app-b
$RUN scenarios/compat_v1.py --base web=http://localhost:8080 --runs 1 --out "runs/l6-back-$$" | grep scenarios=
echo "   priority: $(nulls)"
PRIORITY_ENABLED=on sh tools/rolling-update.sh app-a app-b
