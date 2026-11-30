#!/bin/sh
# Перевірка кінцевого стану в базі після досліду: жодна команда не має кількох активних заявок
# (обидва канали), кількість заявок за каналами й станами.
#   sh scenarios/check_db.sh [district]
set -eu
PSQL="${PSQL:-docker compose exec -T postgres psql -U app -d app}"  # psql у контейнері: на хості psql не потрібен
D="${1:-saltivka}"
echo "-- заявки району $D за каналом і станом"
$PSQL -X -c "SELECT channel, status, count(*) FROM help_request WHERE district_id = '$D' GROUP BY 1, 2 ORDER BY 1, 2"
echo "-- команди з кількома активними заявками (очікується 0 рядків)"
$PSQL -X -c "SELECT team_id, count(*) FROM help_request WHERE district_id = '$D' AND status = 'assigned' GROUP BY 1 HAVING count(*) > 1"
