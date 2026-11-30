#!/bin/sh
# DPC ЛР5: потік team-status. Контрольні набори генерує засіб каркаса (райони ctl-*), надсилає jsonl_to_kafka.
#   О5.2 + О5.5 — normal: потік = пакетний розрахунок;  О5.1 — duplicates: дублі не змінюють результат;
#   О5.4 — примусове завершення stream посеред потоку й відновлення з тієї самої контрольної точки;
#   О5.3 — late з двома WATERMARK_MINUTES (2 і 15).
#   export API_TOKEN=dev-token; sh scenarios/dpc_lab5.sh
set -eu
PSQL="${PSQL:-docker compose exec -T postgres psql -U app -d app}"  # psql у контейнері: на хості psql не потрібен
cd "$(dirname "$0")/.."
DPC="${DPC_URL:-http://localhost:8000}"
H="Authorization: Bearer ${API_TOKEN:-dev-token}"
GEN="uv run --no-project --python 3.14 python tools/generator/generate_events.py tools/generator/events.c30.json --extend tools/generator/events_c30.py"
for s in normal duplicates late; do $GEN --scenario $s --out data/events/$s.jsonl; done
cp data/events/normal.jsonl data/events/control.jsonl

fresh() {  # чистий старт потокової задачі: тема, контрольна точка, таблиця результатів
  docker compose stop stream >/dev/null
  docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --delete --topic team-status >/dev/null 2>&1 || true
  sleep 2
  docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --topic team-status --partitions 1 >/dev/null
  rm -rf data/checkpoints/stream
  $PSQL -Xqc "TRUNCATE panel_delta"
  WATERMARK_MINUTES=${1:-10} docker compose up -d stream >/dev/null
}
send() { uv run tools/jsonl_to_kafka.py "data/events/$1.jsonl" team-status --key district --bootstrap localhost:9094 --pace-ms ${2:-0}; }
compare() {  # файл подій для пакетного розрахунку
  sleep "${WAIT_S:-60}"
  curl -s -H "$H" "$DPC/v1/panel/batch?source=$1.jsonl" | python3 -c "
import json,sys;d=json.load(sys.stdin);c=d['comparison_with_stream'];print('  потік = пакет:',c['equal'],'меж:',c['compared'],c['differences'][:3])"
}
echo "== О5.2/О5.5: normal"; fresh; send normal; compare normal
echo "== О5.1: duplicates (5 % точних копій) — результат той самий, що для normal"; fresh; send duplicates; compare normal
echo "== О5.4: відмова посеред потоку"
fresh; send normal 20 & sleep 20; docker compose kill stream; wait
$PSQL -XAtc "SELECT 'до відновлення записано меж: ' || count(*) FROM panel_delta"
docker compose up -d stream; compare normal
$PSQL -XAtc "SELECT 'записів на (район, межу): ' || max(c) FROM (SELECT count(*) c FROM panel_delta GROUP BY district, window_end) t"
echo "== О5.3: late (10 % подій затримано на 1–10 хв), WATERMARK_MINUTES = 2 і 15"
for wm in 2 15; do
  fresh $wm; send late; sleep "${WAIT_S:-60}"
  curl -s -H "$H" "$DPC/v1/panel/batch?source=late.jsonl" | python3 -c "
import json,sys;d=json.load(sys.stdin);s=sum(r['events'] for r in d['items']);c=d['comparison_with_stream']
print('  WATERMARK=$wm хв: меж, що збіглися з пакетом:', c['compared']-len(c['differences']), 'з', c['compared'])"
  $PSQL -XAtc "SELECT '  враховано подій потоком: ' || coalesce(sum(events),0) FROM panel_delta WHERE district LIKE 'ctl-%'"
done
echo "  усього подій у файлі (без tick): $(grep -vc '\"tick\"' data/events/late.jsonl)"
fresh
