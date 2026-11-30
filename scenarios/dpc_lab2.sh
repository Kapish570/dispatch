#!/bin/sh
# DPC ЛР2: точність n і 2n (О2.2), спільна сума (О2.4), прискорення та одна гіпотеза (О2.3).
#   export API_TOKEN=dev-token; sh scenarios/dpc_lab2.sh
set -eu
cd "$(dirname "$0")/.."
DPC="${DPC_URL:-http://localhost:8000}"
RUN="${RUN:-uv run --no-project --python 3.14 python tools/workload/run.py}"
i=0
compute() {  # mode workers n method [start_method] [check] [додаткові --set ...]
  i=$((i + 1))
  c_mode=$1 c_w=$2 c_n=$3 c_meth=$4 c_sm=${5:-forkserver} c_chk=${6:-on}
  if [ $# -ge 6 ]; then shift 6; else shift $#; fi
  $RUN scenarios/dpc_compute.py --base dpc=$DPC --env dpc_token=API_TOKEN --set mode=$c_mode --set workers=$c_w --set n=$c_n \
    --set method=$c_meth --set start_method=$c_sm --set check=$c_chk "$@" --runs 1 --timeout 300 --scenario-timeout 300 \
    --out "runs/c-$$-$i" | grep -E "^(RESULT|PROFILE)"
}
echo "== О2.2: похибка для n і 2n (відношення ≈ 4 для 2-го порядку, ≈ 16 для Сімпсона)"
for m in midpoint trapezoid simpson; do compute local 2 100 $m forkserver off; compute local 2 200 $m forkserver off; done
echo "== О2.4: режими спільної суми, n = 2 000 000, 4 частини"
for mode in none lock local; do compute $mode 4 2000000 midpoint; done
echo "== О2.3: прискорення, n = 20 000 000, по 3 виміри"
sh scenarios/speedup.sh
echo "== О2.3: профіль частин для p = 4 (процесорний і повний час кожної частини)"
compute local 4 20000000 midpoint forkserver on --set profile=on
echo "== О2.3: гіпотеза — прискорення обмежене кількістю ядер (cpu ≈ wall/2 при 4 процесах на 2 ядрах);"
echo "   зміна одного параметра: розмір пулу processes=2 при тих самих 4 частинах і тій самій точності"
for k in 1 2 3; do compute local 4 20000000 midpoint forkserver on --set processes=2; done
