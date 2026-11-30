#!/bin/sh
# Web О4.4: керовані відмови publisher_before_send і after_external_before_commit (docker compose запущено).
# Після кожної відмови процес аварійно завершується, Docker його перезапускає; перевіряється, що подія
# опублікована й оброблена, ефект у симуляторі один, сповіщення одне.
#   export API_TOKEN=dev-token; sh scenarios/web_faults.sh
set -eu
cd "$(dirname "$0")/.."
RUN="${RUN:-uv run --no-project --python 3.14 python tools/workload/run.py}"
for place in publisher_before_send after_external_before_commit; do
  svc=publisher; [ "$place" = after_external_before_commit ] && svc=worker
  echo "== відмова $place у $svc"
  docker compose exec -T "$svc" touch "/faults/$place"
  $RUN scenarios/web_dispatch.py --base web=http://localhost:8080 --base sim=http://localhost:8090 \
    --runs 1 --scenario-timeout 120 --out "runs/fault-$place-$(date +%H%M%S)" | grep -E "RESULT|scenarios="
  docker compose logs --since 3m "$svc" | grep -E "fault.hit" | tail -1
  curl -s http://localhost:8090/effects | python3 -c "import json,sys;d=json.load(sys.stdin);print('ключів з кількома ефектами:', d['keys_with_duplicates'])"
done
