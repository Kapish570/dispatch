#!/bin/sh
# DPC ЛР1: 10 дзвінків на 3 команди (О1.4, locked), переповнення черги й p95 /health під навантаженням (О1.2).
# Середовище: docker compose up; QUEUE_CAPACITY=50, WORKERS=4, повільний виклик 200–900 мс.
#   export API_TOKEN=dev-token; sh scenarios/dpc_lab1.sh
set -eu
PSQL="${PSQL:-docker compose exec -T postgres psql -U app -d app}"  # psql у контейнері: на хості psql не потрібен
cd "$(dirname "$0")/.."
DPC="${DPC_URL:-http://localhost:8000}"
RUN="${RUN:-uv run --no-project --python 3.14 python tools/workload/run.py}"
$PSQL -Xq < db/reset_test.sql
echo "== О1.4: 10 одночасних дзвінків на 3 команди (test-race)"
$RUN scenarios/dpc_hotline.py --base dpc=$DPC --env dpc_token=API_TOKEN --set district=test-race \
  --runs 10 --rate 1000 --concurrency 10 --out "runs/dpc-race-$$" | grep scenarios=
curl -s -H "Authorization: Bearer $API_TOKEN" $DPC/v1/district-teams/test-race; echo
echo "== О1.2: 3000 запитів від 20 паралельних клієнтів (~4 с), черга 50, 4 обробники; паралельно 400 GET /health (4 клієнти)"
python3 tools/load.py $DPC/v1/assignment-requests scenarios/bodies/hotline.json --requests 3000 --concurrency 20 \
  > "/tmp/dpc-flood-$$.txt" &
sleep 0.3
python3 tools/load.py $DPC/health --method GET --requests 400 --concurrency 4
wait
cat "/tmp/dpc-flood-$$.txt"
curl -s $DPC/metrics | python3 -c "import json,sys;m=json.load(sys.stdin);print({k:m[k] for k in ('queue_length','queue_capacity','workers','processing','rejected','full_ms_p50','full_ms_p95','full_ms_p99')})"
