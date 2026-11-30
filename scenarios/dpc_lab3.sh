#!/bin/sh
# DPC ЛР3 (EXECUTION=ray): відмова after_effect_before_ack (О3.4) та межа незавершених задач (О3.2).
#   export API_TOKEN=dev-token; sh scenarios/dpc_lab3.sh
# FAULT_TOUCH — як увімкнути відмову (типово — прапорець у спільному томі faults через вузол Ray).
set -eu
PSQL="${PSQL:-docker compose exec -T postgres psql -U app -d app}"  # psql у контейнері: на хості psql не потрібен
cd "$(dirname "$0")/.."
DPC="${DPC_URL:-http://localhost:8000}"
RUN="${RUN:-uv run --no-project --python 3.14 python tools/workload/run.py}"
FAULT_TOUCH="${FAULT_TOUCH:-docker compose exec -T ray-head touch /faults/after_effect_before_ack}"
$PSQL -Xq < db/reset_test.sql
echo "== О3.4: прапорець відмови; 5 дзвінків на 3 команди"
$FAULT_TOUCH
$RUN scenarios/dpc_hotline.py --base dpc=$DPC --env dpc_token=API_TOKEN --set district=test-race \
  --runs 5 --rate 1000 --concurrency 5 --scenario-timeout 60 --out "runs/ray-fault-$$" | grep scenarios=
sleep 5   # повтор задачі Ray після аварії виконавця відбувається вже після кінцевого стану запиту
$PSQL -XAc "SELECT request_id, decision, team_id, attempts FROM assignment_effect
                          WHERE request_id IN (SELECT id FROM assignment_request WHERE district_id = 'test-race') ORDER BY 1"
$PSQL -XAc "SELECT team_id, count(*) FROM help_request WHERE district_id = 'test-race' GROUP BY 1"
curl -s -H "Authorization: Bearer $API_TOKEN" $DPC/v1/district-teams/test-race; echo
echo "== О3.2: 200 дзвінків, 50 паралельних клієнтів; найбільше in_flight за час навантаження"
python3 tools/load.py $DPC/v1/assignment-requests scenarios/bodies/hotline.json --requests 200 --concurrency 50 > "/tmp/ray-load-$$.txt" &
max=0; for i in $(seq 1 40); do
  v=$(curl -s $DPC/metrics | python3 -c "import json,sys;m=json.load(sys.stdin);print(m['in_flight'], m['queue_length'])")
  set -- $v; [ "$1" -gt "$max" ] && max=$1; echo "  in_flight=$1 queue_length=$2"; sleep 0.25
done | tail -5
wait; cat "/tmp/ray-load-$$.txt"
