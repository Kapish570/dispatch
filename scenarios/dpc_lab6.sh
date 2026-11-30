#!/bin/sh
# DPC ЛР6: перехід ролі (О6.1), пауза старого власника довше TTL (О6.3), той самий сценарій без перевірки покоління.
#   export API_TOKEN=dev-token; sh scenarios/dpc_lab6.sh
# PAUSE/RESUME/STOP/START — як призупинити й зупинити координатор (типово docker compose).
set -eu
PSQL="${PSQL:-docker compose exec -T postgres psql -U app -d app}"  # psql у контейнері: на хості psql не потрібен
cd "$(dirname "$0")/.."
DPC="${DPC_URL:-http://localhost:8000}"
H="Authorization: Bearer ${API_TOKEN:-dev-token}"
PAUSE="${PAUSE:-docker compose pause}"; RESUME="${RESUME:-docker compose unpause}"
STOP="${STOP:-docker compose kill}"; START="${START:-docker compose up -d}"
FENCING_OFF="${FENCING_OFF:-env FENCING=off docker compose up -d dpc}"; FENCING_ON="${FENCING_ON:-docker compose up -d dpc}"
owner() { curl -s -H "$H" $DPC/v1/coordinator | python3 -c "import json,sys;print(json.load(sys.stdin)['owner'])"; }
$PSQL -Xq < db/reset_test.sql
sleep 8
echo "== О6.1: власник $(owner); зупиняю його й вимірюю час до появи нового власника"
old=$(owner); t0=$(python3 -c "import time;print(time.time())"); $STOP $old >/dev/null
while [ "$(owner)" = "$old" ] || [ "$(owner)" = "None" ]; do sleep 0.1; done
python3 -c "import time;print('  новий власник: $(owner), перехід ролі: %.1f с (від зупинки власника до появи ключа ролі нового власника)' % (time.time()-$t0))"
$START $old >/dev/null; sleep 5
echo "== О6.3: призупиняю власника $(owner) на 9 с (TTL 5 с)"
old=$(owner); $PAUSE $old >/dev/null; sleep 9; $RESUME $old >/dev/null; sleep 4
curl -s -H "$H" $DPC/v1/coordinator; echo
curl -s -H "$H" "$DPC/v1/history?limit=500" | python3 -c "
import json,sys;d=json.load(sys.stdin);rej=[i for i in d['items'] if not i['accepted']]
print('  відхилені записи старого покоління:', [(r['owner'], r['generation'], r['op'], r['reason']) for r in rej][:3])"
curl -s -H "$H" $DPC/v1/history/check; echo
echo "== Детермінований сценарій двох власників: з перевіркою покоління (район coord)"
python3 scenarios/fencing_demo.py "$DPC" coord
echo "== Той самий сценарій без перевірки покоління (окремий район coord-unfenced, dpc з FENCING=off)"
$FENCING_OFF >/dev/null; sleep 2; until curl -sf $DPC/health >/dev/null; do sleep 1; done
python3 scenarios/fencing_demo.py "$DPC" coord-unfenced
$FENCING_ON >/dev/null; sleep 2; until curl -sf $DPC/health >/dev/null; do sleep 1; done
$PSQL -Xq < db/reset_test.sql   # координатори знову реєструють свої покоління
