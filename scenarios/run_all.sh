#!/bin/sh
# Підготовлені сценарії перевірки виконаних пунктів обох курсів однією командою (стенд запущено:
# docker compose up -d --build; дані Spark згенеровано — README, «Запуск»).
#   export API_TOKEN=dev-token
#   sh scenarios/run_all.sh            # усе
#   sh scenarios/run_all.sh web        # лише Web;  sh scenarios/run_all.sh dpc — лише DPC
# Потрібні: Docker Compose, uv, Node.js 22 (на Windows — Git Bash або WSL). Досліди, що перезапускають сервіси в іншому режимі (DPC без захисту,
# ЛР6 Web), — окремими командами з README.
set -eu
PSQL="${PSQL:-docker compose exec -T postgres psql -U app -d app}"  # psql у контейнері: на хості psql не потрібен
cd "$(dirname "$0")/.."
PART="${1:-all}"
RUN="${RUN:-uv run --no-project --python 3.14 python tools/workload/run.py}"
WEB=http://localhost:8080; A=http://localhost:8001; B=http://localhost:8002; DPC=http://localhost:8000
OUT="runs/all-$(date +%Y%m%d-%H%M%S)"
reset() { $PSQL -Xq < db/reset_test.sql; }

if [ "$PART" != dpc ]; then
  echo "######## Web"
  echo "== ЛР1–ЛР3: головна операція, список, 404/422, вхід, доступ, If-Match, повторне скасування"; reset
  $RUN scenarios/web_flow.py --base web=$WEB --runs 6 --out $OUT/web-flow
  echo "== О2.1: 10 заявок на 3 команди через app-a і app-b (очікується 3×201 і 7×409)"; reset
  $RUN scenarios/web_race.py --base a=$A --base b=$B --runs 10 --rate 1000 --concurrency 10 --out $OUT/web-race
  sh scenarios/check_db.sh saltivka
  echo "== О2.2: ключ ідемпотентності"; reset
  $RUN scenarios/web_idempotency.py --base a=$A --base b=$B --runs 3 --out $OUT/web-idem
  echo "== О2.3–О2.4: аварія after_commit_before_response і повтори клієнта"
  docker compose exec -T app-a touch /faults/after_commit_before_response
  node client/tests/retry.test.mjs
  echo "== ЛР4: довга операція через симулятор, один ефект за ключем"
  $RUN scenarios/web_dispatch.py --base web=$WEB --base sim=http://localhost:8090 --runs 5 --concurrency 5 \
    --scenario-timeout 120 --out $OUT/web-dispatch
  echo "== О4.4: керовані відмови publisher_before_send і after_external_before_commit"
  sh scenarios/web_faults.sh
  echo "== ЛР5: два шлюзи, один користувач, вихід — 1008; клієнт стрічки"
  uv run scenarios/ws_two_gateways.py
  node client/tests/feed.test.mjs
  echo "== О6.2: запити клієнта попередньої версії"
  $RUN scenarios/compat_v1.py --base web=$WEB --runs 1 --out $OUT/compat
fi

if [ "$PART" != web ]; then
  echo "######## DPC"
  sh scenarios/dpc_lab1.sh
  sh scenarios/dpc_lab2.sh
  sh scenarios/dpc_lab3.sh
  echo "== Спільний сценарій: сайт і гаряча лінія змінюють один ресурс"; reset
  $RUN scenarios/joint_flow.py --base web=$WEB --base dpc=$DPC --env dpc_token=API_TOKEN --set district=test-race \
    --runs 6 --rate 1000 --concurrency 6 --out $OUT/joint
  sh scenarios/check_db.sh test-race
  sh scenarios/dpc_lab4.sh
  sh scenarios/dpc_lab5.sh
  sh scenarios/dpc_lab6.sh
fi
reset
