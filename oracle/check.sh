#!/bin/sh
# Сверка с движком на Go: копирует три его пакета во временную папку и сравнивает сводки по всем plans/*.json.
# Репозиторий движка только читается. Использование: oracle/check.sh ПУТЬ/generator/engine
set -eu
root=$(cd "$(dirname "$0")/.." && pwd)
engine=${1:?нужен путь к generator/engine}
tmp=$(mktemp -d); trap 'rm -r "$tmp"' EXIT
mkdir -p "$tmp/internal/oracle"
printf 'module capacitylab.dev/engine\n\ngo 1.26.0\n' > "$tmp/go.mod"
for p in dispatch schedule histogram; do
  mkdir "$tmp/internal/$p"
  cp "$engine/internal/$p/$p.go" "$tmp/internal/$p/"
done
cp "$root/oracle/oracle_test.go" "$tmp/internal/oracle/"
(cd "$tmp" && go test -c -o oracle.test ./internal/oracle)
run() {
  plan=$1
  n=$(basename "$plan" .json)
  PLAN=$plan OUT=$tmp/$n.go.json "$tmp/oracle.test" -test.run TestOracle > "$tmp/$n.log" || { cat "$tmp/$n.log"; exit 1; }
  "${LOADGEN:-$root/loadgen}" simulate "$plan" > "$tmp/$n.blood.json"
}
pids=
for plan in "$root"/plans/*.json; do run "$plan" & pids="$pids $!"; done
for p in $pids; do wait "$p"; done
python3 -I - "$tmp" "$root/plans" <<'P'
import glob, json, os, sys
bad = 0
for plan in sorted(glob.glob(sys.argv[2] + "/*.json")):
    n = os.path.basename(plan)[:-5]
    a, b = ([json.loads(l) for l in open(f"{sys.argv[1]}/{n}.{x}.json")] for x in ("go", "blood"))
    diff = [] if len(a) == len(b) else [("stages", len(a), len(b))]
    for x, y in zip(a, b):
        for k in x:
            same = abs(x[k] - y[k]) <= 1e-9 * max(1, abs(x[k])) if isinstance(x[k], float) else x[k] == y[k]
            if not same: diff.append((x["id"], k, x[k], y[k]))
    bad += bool(diff)
    print(("DIFF " if diff else "same ") + n, sum(x["planned"] for x in a), "ticks", *diff, sep="\n  " if diff else " ")
sys.exit(bad > 0)
P
