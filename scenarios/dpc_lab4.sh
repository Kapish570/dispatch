#!/bin/sh
# DPC ЛР4: дані (О4.1), звіт через API і еталон (О4.2–О4.3), план і перекіс (О4.4).
# Дані генерує засіб каркаса в ./data (його бачать контейнери як /data):
#   uv run tools/generator/generate_history.py tools/generator/history.c30.json --out data --extend tools/generator/columns_c30.py
#   export API_TOKEN=dev-token; sh scenarios/dpc_lab4.sh
set -eu
cd "$(dirname "$0")/.."
DPC="${DPC_URL:-http://localhost:8000}"
H="Authorization: Bearer ${API_TOKEN:-dev-token}"
refresh() {  # тіло запиту
  curl -s -X POST -H "$H" -H 'Content-Type: application/json' -d "$1" $DPC/v1/reports/main/refresh; echo
  until curl -s -H "$H" $DPC/v1/reports/main | python3 -c "import json,sys;sys.exit(json.load(sys.stdin)['state']=='running')"; do sleep 2; done
  curl -s -H "$H" $DPC/v1/reports/main | python3 -c "import json,sys;d=json.load(sys.stdin);print('  стан:', d['state'], 'run:', d['published_run'], 'рядків:', len(d['rows']))"
  curl -s -H "$H" $DPC/v1/reports/main/reference | python3 -c "import json,sys;print('  порівняння з еталоном:', json.load(sys.stdin)['comparison_with_published'])"
  run=$(curl -s -H "$H" $DPC/v1/reports/main | python3 -c "import json,sys;print(json.load(sys.stdin)['published_run'])")
  grep -oE "(BroadcastHashJoin|SortMergeJoin|Exchange hashpartitioning\([a-z_#0-9, ]*\)|HashAggregate\(keys=\[[a-z_#0-9, ]*\], functions=\[partial_[a-z]*)" "data/reports/runs/$run/_plan.txt" | sort | uniq -c
}
echo "== О4.2–О4.3: звіт за замовчуванням (з'єднання з розсиланням довідника, AQE)"
refresh '{}'
# Тривалості й записи задач стадій: python3 tools/spark_stages.py http://localhost:18080 (сервер історії)
echo "== О4.4 a) з'єднання з перетасуванням, без AQE — очікується перекіс: гарячий ключ (40 %) в одній частині"
refresh '{"partitions": 8, "aqe": false, "broadcast": false}'
echo "== О4.4 b) те саме + AQE (поділ перекошених частин з'єднання)"
refresh '{"partitions": 8, "aqe": true, "broadcast": false}'
echo "== О4.4 c) те саме без AQE, соління гарячого ключа (8 солей, рядок довідника дублюється)"
refresh '{"partitions": 8, "aqe": false, "broadcast": false, "salt": 8}'
