#!/bin/sh
# О2.3: прискорення S_p = T_1 / T_p. Кожне p виконується RUNS разів через API (tools/workload),
# час береться з поля wall_s відповіді; таблицю будує tools/bench_table.py.
#   sh scenarios/speedup.sh            (DPC на http://localhost:8000, API_TOKEN у середовищі)
set -eu
RUNS="${RUNS:-3}"
N="${N:-20000000}"
OUT="runs/speedup-$$"
mkdir -p "$OUT"
echo "workers,seconds" > "$OUT/runs.csv"
for p in 1 2 4; do
  ${RUN:-uv run --no-project --python 3.14 python tools/workload/run.py} scenarios/dpc_compute.py \
    --base dpc=http://localhost:8000 --env dpc_token=API_TOKEN --set workers=$p --set n=$N \
    --runs "$RUNS" --pause 1 --out "$OUT/p$p" 2>/dev/null \
    | sed -n 's/^RESULT workers=\([0-9]*\) .* wall_s=\([0-9.]*\) .*/\1,\2/p' >> "$OUT/runs.csv"
done
python3 tools/bench_table.py "$OUT/runs.csv"
